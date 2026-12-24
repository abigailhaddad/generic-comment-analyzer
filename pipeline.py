#!/usr/bin/env python3
"""
Generic Regulation Comment Analysis Pipeline

A simple pipeline for analyzing public comments on federal regulations.
Fetches comments, analyzes them with LLM, and stores results in PostgreSQL.

Usage: python pipeline.py --csv comments.csv [--sample N] [--model gemini-2.0-flash]
"""

import argparse
import collections
import hashlib
import json
import math
import os
import csv
import re
import sys
import logging
import base64
import time
from pathlib import Path
from typing import List, Dict, Any, Optional

# Import attachment utilities
from attachment_utils import download_attachment, extract_text_from_file, process_attachments
import random
from dotenv import load_dotenv
import docx
import psycopg2
from psycopg2.extras import RealDictCursor
import pandas as pd
from tqdm import tqdm
import asyncio
import aiohttp
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Load environment variables from the .env next to this script (robust to chdir)
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env'))

# Import the generic comment analyzer
import comments_received
from comment_analyzer import CommentAnalyzer, LLMCredentialsError

# Simple logging setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('pipeline.log', mode='w'),
    ],
)
logger = logging.getLogger(__name__)

def load_yaml_config():
    """Load full analyzer config from analyzer_config.yaml (or .json fallback)."""
    import yaml

    for config_file, loader in [('analyzer_config.yaml', yaml.safe_load), ('analyzer_config.json', json.load)]:
        if os.path.exists(config_file):
            try:
                with open(config_file, 'r') as f:
                    config = loader(f)
                    logger.info(f"Loaded config from {config_file}")
                    return config
            except Exception as e:
                logger.warning(f"Failed to load config from {config_file}: {e}")

    logger.warning("No analyzer_config found, using defaults")
    return {}


def load_regulation_info():
    """Load regulation name and docket ID from analyzer config."""
    config = load_yaml_config()
    regulation_name = config.get('regulation_name', 'Unknown Regulation')
    docket_id = 'REG-2025-001'
    logger.info(f"Regulation: {regulation_name}")
    return regulation_name, docket_id


def load_regex_flags():
    """Load regex flag definitions from analyzer config.

    Returns a dict of {flag_name: [compiled_regex, ...]}.
    """
    config = load_yaml_config()
    regex_flags = config.get('regex_flags', {})
    compiled = {}
    for flag_name, flag_def in regex_flags.items():
        patterns = flag_def.get('patterns', []) if isinstance(flag_def, dict) else []
        compiled[flag_name] = [re.compile(p, re.IGNORECASE) for p in patterns]
    return compiled



def load_column_mapping() -> Dict[str, str]:
    """Load column mappings from config file."""
    # column_mapping.json is a shared regulations.gov schema — it lives next to the
    # code at the repo root, not in the per-regulation dir we chdir into.
    shared_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'column_mapping.json')
    try:
        if os.path.exists(shared_path):
            with open(shared_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        else:
            logger.warning("No column_mapping.json found, using default mappings")
            # Fallback to common column names
            return {
                'text': 'Comment',
                'id': 'Document ID', 
                'date': 'Posted Date',
                'received_date': 'Received Date',
                'first_name': 'First Name',
                'last_name': 'Last Name',
                'organization': 'Organization Name',
                'attachment_files': 'Attachment Files'
            }
    except Exception as e:
        logger.error(f"Failed to load column mapping: {e}")
        return {}

def _stance_bucket(analysis: Any) -> str:
    """Coarse stance bucket ('Oppose'/'Support'/'other'/'') from an analysis dict.
    Used to detect reuse-cache text-keys that map to conflicting stances."""
    if not isinstance(analysis, dict):
        return ''
    stances = analysis.get('stances')
    if stances is None:
        return ''
    try:
        items = list(stances)
    except TypeError:
        return ''
    t = ' | '.join(str(x) for x in items)
    if 'Position: Oppose' in t:
        return 'Oppose'
    if 'Position: Support' in t:
        return 'Support'
    return 'other'


def read_comments_from_csv(csv_file: str, limit: Optional[int] = None, sample_size: Optional[int] = None, random_seed: int = 42, use_gemini: bool = False) -> List[Dict[str, Any]]:
    """Read comments from CSV file and return as list of dicts."""
    logger.info(f"Reading comments from {csv_file}")
    
    # Set random seed for reproducibility
    random.seed(random_seed)
    logger.info(f"Using random seed: {random_seed} for reproducible sampling")
    
    # Load column mappings
    column_mapping = load_column_mapping()
    if not column_mapping:
        logger.error("No column mappings available")
        return []

    # Load regex flags from config
    regex_flags = load_regex_flags()
    
    # Create attachments directory
    attachments_dir = "attachments"
    os.makedirs(attachments_dir, exist_ok=True)
    
    # First pass: collect basic comment info without processing attachments
    all_rows = []
    with open(csv_file, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for i, row in enumerate(reader):
            if limit and i >= limit:
                break
            all_rows.append(row)
    
    # Apply sampling if requested
    if sample_size and len(all_rows) > sample_size:
        logger.info(f"Sampling {sample_size} comments from {len(all_rows)} total")
        all_rows = random.sample(all_rows, sample_size)
    
    # regulations.gov assigns a unique Tracking Number to every real public
    # submission; the docket's rule document, notices, and empty/withdrawn rows
    # have none. When the column is reliably populated (vast majority of rows) we
    # use its absence to drop those non-comment rows. Guarded by the ratio so an
    # export that simply lacks the column doesn't get everything filtered out.
    tn_present = sum(1 for r in all_rows if (r.get('Tracking Number', '') or '').strip())
    use_tracking_filter = bool(all_rows) and tn_present / len(all_rows) > 0.9
    non_comment_skipped = 0

    # Second pass: process the selected comments with attachments
    logger.info("Processing comments and downloading attachments...")
    comments = []
    seen_ids: Dict[str, int] = {}   # track Document IDs to disambiguate duplicates
    dup_id_count = 0
    for i, row in enumerate(all_rows):
        # Extract comment ID and text using column mappings
        comment_id = (row.get(column_mapping.get('id', '')) or
                     row.get('Document ID') or
                     row.get('id') or
                     f"comment_{i}")

        tracking_number = (row.get('Tracking Number', '') or '').strip()
        # Drop non-comment rows (rule document, notices, empty submissions) when
        # Tracking Number is a reliable signal for this export.
        if use_tracking_filter and not tracking_number:
            non_comment_skipped += 1
            continue

        comment_text = (row.get(column_mapping.get('text', '')) or
                       row.get('Comment', '')).strip()

        # Check for attachments using column mapping
        attachment_col = column_mapping.get('attachment_files', 'Attachment Files')
        has_attachments = row.get(attachment_col, '').strip()

        # Skip empty comments without attachments
        if not comment_text and not has_attachments:
            continue
        
        # Process attachments
        attachment_text = ""
        attachment_status = None
        if has_attachments:
            logger.info(f"Processing attachments for comment {comment_id}")
            attachment_text, attachment_status = process_attachments(row, attachments_dir, attachment_col, use_gemini=use_gemini)
        
        # Combine comment text and attachment text
        full_text = comment_text
        if attachment_text:
            if full_text:
                full_text += f"\n\n--- ATTACHMENT CONTENT ---\n{attachment_text}"
            else:
                full_text = attachment_text
        
        # Skip if still no text
        if not full_text.strip():
            continue
        
        # Build submitter name from first/last name or use combined field
        submitter = ""
        
        # First check if there's a mapped submitter field
        if 'submitter' in column_mapping:
            submitter = row.get(column_mapping['submitter'], '').strip()
        
        # If no submitter found, try first/last name fields
        if not submitter:
            first_name_col = column_mapping.get('first_name', 'First Name')
            last_name_col = column_mapping.get('last_name', 'Last Name')
            
            first_name = row.get(first_name_col, '').strip()
            last_name = row.get(last_name_col, '').strip()
            
            if first_name or last_name:
                submitter = f"{first_name} {last_name}".strip()
            else:
                # Try other common submitter fields as fallback
                submitter = (row.get('Submitter Name', '') or 
                            row.get('submitter', '') or 
                            row.get('Author', ''))
        
        # Disambiguate duplicate Document IDs. The regulations.gov bulk export
        # sometimes assigns the SAME Document ID to two DIFFERENT comments (e.g.
        # OMB-2026-0034 had ~10). They are genuinely distinct comments. Suffix the
        # later occurrences with their Tracking Number (unique per submission, so
        # the id is STABLE across re-runs and traceable), falling back to a
        # positional -dupN only if the Tracking Number is missing. The first
        # occurrence keeps the bare Document ID, so its regulations.gov link and
        # displayed comment number are unaffected; the suffix only prevents silent
        # downstream collisions (comment_detail keying, reuse, campaign detection).
        if comment_id in seen_ids:
            seen_ids[comment_id] += 1
            dup_id_count += 1
            suffix = tracking_number if tracking_number else f"dup{seen_ids[comment_id]}"
            comment_id = f"{comment_id}#{suffix}"
        else:
            seen_ids[comment_id] = 1

        comment_data = {
            'id': comment_id,
            'text': full_text,
            'comment_text': comment_text,
            'attachment_text': attachment_text,
            'attachment_status': attachment_status,
            'submitter': submitter,
            'organization': row.get(column_mapping.get('organization', 'Organization Name'), ''),
            # Two different dates, and readers mean the first one. `received_date`
            # is when the commenter submitted; `date` is when regulations.gov
            # published it, which on this docket runs a median of 4 days and up to
            # 32 days later — and therefore well past the comment deadline, which
            # is nonsense read as a submission date.
            'date': row.get(column_mapping.get('date', 'Posted Date'), ''),
            'received_date': row.get(column_mapping.get('received_date', 'Received Date'), ''),
        }

        # Apply regex-based flags from config (no LLM needed)
        for flag_name, patterns in regex_flags.items():
            comment_data[flag_name] = any(p.search(full_text) for p in patterns)
        
        comments.append(comment_data)

    if non_comment_skipped:
        logger.info(f"Skipped {non_comment_skipped} non-comment rows with no Tracking Number "
                    f"(rule document / notices / empty submissions).")
    if dup_id_count:
        logger.warning(f"Found {dup_id_count} duplicate Document IDs in {csv_file} "
                       f"(same ID, different comment text). Suffixed the later ones with "
                       f"#<TrackingNumber> so they are treated as distinct comments.")
    logger.info(f"Loaded {len(comments)} comments")
    return comments

def create_dedup_table(comments: List[Dict[str, Any]]) -> tuple[List[Dict[str, Any]], Dict[str, List[Dict[str, Any]]]]:
    """Create deduplication table and return unique comments with mapping."""
    logger.info("Creating deduplication table...")
    
    # Group by combined text content
    text_groups = {}
    for comment in comments:
        text_key = comment['text'].strip().lower()
        if text_key not in text_groups:
            text_groups[text_key] = []
        text_groups[text_key].append(comment)
    
    # Create unique comments list with duplication stats
    unique_comments = []
    duplicate_mapping = {}
    
    for text_key, group in text_groups.items():
        # Use the first comment as the representative
        representative = group[0].copy()
        
        # Add duplication tracking fields
        representative['total_count'] = len(group)
        representative['is_unique'] = len(group) == 1
        representative['duplication_count'] = len(group)  # Raw count of duplicates
        representative['duplication_ratio'] = len(group)  # Will be updated later with correct ratio
        
        # Store all IDs that have this content
        representative['duplicate_ids'] = [c['id'] for c in group]
        
        unique_comments.append(representative)
        
        # Map text key to full group for later merging
        duplicate_mapping[text_key] = group
    
    total_comments = len(comments)
    unique_count = len(unique_comments)
    
    # Update each unique comment with the correct ratio based on total dataset
    for unique_comment in unique_comments:
        group_size = unique_comment['duplication_count']
        # Calculate the fraction: if half the comments are this duplicate, it's 1/2
        from fractions import Fraction
        fraction = Fraction(group_size, total_comments)
        unique_comment['duplication_ratio'] = f"1/{total_comments//group_size}"
    
    logger.info(f"Deduplication complete:")
    logger.info(f"  Total comments: {total_comments}")
    logger.info(f"  Unique content: {unique_count}")
    logger.info(f"  Duplication ratio: {total_comments/unique_count:.1f}x average")
    logger.info(f"  Will analyze {unique_count} unique pieces of content")
    
    return unique_comments, duplicate_mapping

# Quote fields that can be lifted from the "Submitter:"/"Organization:" lines the
# analyzer prepends to the comment text, rather than from the text itself. Each maps
# to the field it justifies, cleared alongside it when the quote isn't this
# commenter's. entity_type is deliberately absent: it is an inference about what kind
# of commenter this is, and stays right for the group even when the name doesn't.
def identity_quote_fields(config: Dict[str, Any]) -> Dict[str, Optional[str]]:
    """The quote-field -> justified-field map, keyed by whatever field this
    regulation's config actually names as the entity_type quote (`justifies:
    entity_type`) rather than assuming the literal string 'entity_name' --
    some regulations rename it (e.g. USBC-2026-0628 uses entity_type_quote)
    to stop it being confused for an actual submitter name."""
    entity_field = 'entity_name'
    for f in (config or {}).get('fields') or []:
        if isinstance(f, dict) and f.get('justifies') == 'entity_type':
            entity_field = f['name']
            break
    return {
        entity_field: None,
        'state_quote': 'state_identified',
        'political_affiliation_quote': 'political_affiliation',
    }


def localize_identity_quotes(analysis: Any, comment: Dict[str, Any], config: Dict[str, Any] = None) -> Any:
    """Drop identity quotes belonging to a *different* commenter.

    Comments are deduplicated by text, so one analysis is shared by everyone who
    submitted the same words — but `comment_analyzer.analyze_with_timeout` prepends
    "Submitter: <name>" / "Organization: <org>" to that text, so an extracted quote
    can come from whichever commenter happened to be the group's representative and
    then get stamped onto everyone else. (This is how Greg Power's comment came to
    display Erin Brandewie's name: five people submitted "I oppose this proposed
    rule." verbatim.) Keep a quote only when it really appears in this comment's own
    text or metadata; otherwise clear it, along with the value it was the evidence for.

    Returns the analysis unchanged (same object) when nothing needed clearing.
    """
    if not isinstance(analysis, dict):
        return analysis

    own_source = f"{comment.get('submitter', '')} {comment.get('organization', '')} {comment.get('text', '')}"
    localized = None
    for field, justified in identity_quote_fields(config).items():
        quote = analysis.get(field)
        if not quote or validate_extracted_quote(quote, own_source)['valid']:
            continue
        if localized is None:
            localized = dict(analysis)
        localized[field] = ''
        if justified:
            localized[justified] = ''
    return localized if localized is not None else analysis


def merge_analysis_results(unique_analyzed_comments: List[Dict[str, Any]], duplicate_mapping: Dict[str, List[Dict[str, Any]]], config: Dict[str, Any] = None) -> List[Dict[str, Any]]:
    """Merge analysis results back to all original comments."""
    logger.info("Merging analysis results back to full dataset...")

    all_analyzed_comments = []
    localized_count = 0

    for unique_comment in unique_analyzed_comments:
        text_key = unique_comment['text'].strip().lower()

        if text_key in duplicate_mapping:
            group = duplicate_mapping[text_key]
            shared_analysis = unique_comment.get('analysis')
            # Apply the analysis to all comments with this text
            for original_comment in group:
                merged_comment = original_comment.copy()

                # Add the analysis result. Only a group with more than one member can
                # carry another commenter's identity, so skip the check for singletons
                # (the overwhelming majority of comments).
                analysis = shared_analysis
                if len(group) > 1:
                    analysis = localize_identity_quotes(analysis, original_comment, config)
                    if analysis is not shared_analysis:
                        localized_count += 1
                merged_comment['analysis'] = analysis
                merged_comment['analysis_error'] = unique_comment.get('analysis_error')
                merged_comment['model_used'] = unique_comment.get('model_used')
                
                # Add duplication tracking info
                merged_comment['total_count'] = unique_comment['total_count']
                merged_comment['is_unique'] = unique_comment['is_unique'] 
                merged_comment['duplication_count'] = unique_comment['duplication_count']
                merged_comment['duplication_ratio'] = unique_comment['duplication_ratio']
                merged_comment['duplicate_ids'] = unique_comment['duplicate_ids']
                
                all_analyzed_comments.append(merged_comment)
    
    logger.info(f"Merged analysis results to {len(all_analyzed_comments)} total comments")
    if localized_count:
        logger.info(f"Cleared identity quotes belonging to another commenter on {localized_count:,} comments")
    return all_analyzed_comments

def validate_extracted_quote(quote: str, source_text: str, threshold: float = 0.7) -> dict:
    """Check if an extracted quote actually appears in the source text.

    Returns dict with 'valid' bool and 'match_score' float.
    Uses longest common substring ratio as the match metric.
    """
    if not quote or not source_text:
        return {'valid': not bool(quote), 'match_score': 0.0}

    q = quote.lower().strip()
    s = source_text.lower()

    # Exact substring match
    if q in s:
        return {'valid': True, 'match_score': 1.0}

    # Longest common substring ratio
    m, n = len(q), len(s)
    if m == 0:
        return {'valid': True, 'match_score': 0.0}

    # Optimize: only search windows roughly the size of the quote
    best_len = 0
    for i in range(m):
        for j in range(n):
            length = 0
            while i + length < m and j + length < n and q[i + length] == s[j + length]:
                length += 1
            best_len = max(best_len, length)

    score = best_len / m
    return {'valid': score >= threshold, 'match_score': round(score, 3)}


def validate_analysis(analysis: dict, comment_text: str, submitter: str = '', organization: str = '') -> dict:
    """Validate extracted quotes in analysis results against source text + metadata."""
    if not analysis:
        return analysis

    # Validate political affiliation is an actual party
    VALID_PARTIES = {'Republican', 'Democrat', 'Independent', 'Libertarian', 'Green'}
    pol = analysis.get('political_affiliation', '')
    if pol and pol not in VALID_PARTIES:
        logger.warning(f"Invalid political affiliation '{pol}', clearing")
        analysis['political_affiliation'] = ''
        analysis['political_affiliation_quote'] = ''

    # Validate state is a real US state, DC or territory abbreviation
    VALID_STATES = {'AL','AK','AZ','AR','CA','CO','CT','DE','FL','GA','HI','ID','IL','IN','IA','KS','KY','LA','ME','MD','MA','MI','MN','MS','MO','MT','NE','NV','NH','NJ','NM','NY','NC','ND','OH','OK','OR','PA','RI','SC','SD','TN','TX','UT','VT','VA','WA','WV','WI','WY','DC',
                    'PR','GU','VI','AS'}  # territories: residents are commenters too
    state = analysis.get('state_identified', '')
    if state and state not in VALID_STATES:
        logger.warning(f"Invalid state '{state}', clearing")
        analysis['state_identified'] = ''
        analysis['state_quote'] = ''

    combined_source = f"{submitter} {organization} {comment_text}"

    # Validate all quote fields against the combined text
    quote_fields = ['entity_name', 'state_quote', 'political_affiliation_quote', 'key_quote']
    for field in quote_fields:
        quote = analysis.get(field, '')
        if quote:
            result = validate_extracted_quote(quote, combined_source)
            analysis[f'{field}_match_score'] = result['match_score']
            if not result['valid']:
                logger.warning(f"Low match for {field}: score={result['match_score']:.2f}, quote='{quote[:80]}...'")

    return analysis


FALLBACK_MODEL = 'gpt-5.4-mini'  # stronger OpenAI model retried when the primary model errors

# Errors that mean "the account cannot call the API right now", as opposed to a
# problem with this particular comment. These are worth stopping the run over:
# they hit every comment equally, so the data is short through no fault of its own.
_CREDENTIALS_ERROR_MARKERS = (
    'no credits remaining',
    'ratelimiterror',
    'insufficient_quota',
    'exceeded your current quota',
    'authenticationerror',
    'invalid api key',
)


def _is_credentials_error(error: Any) -> bool:
    """True when an analysis failed because the API key was out of credit/invalid."""
    if not error:
        return False
    text = str(error).lower()
    return any(marker in text for marker in _CREDENTIALS_ERROR_MARKERS)


# Thresholds for the quality gate below. Overridable per regulation with a
# `quality_gate:` block in analyzer_config.yaml; the defaults suit a docket whose
# split has been stable for weeks. Set `enabled: false` to turn the gate off.
QUALITY_GATE_DEFAULTS = {
    'min_batch': 50,            # smaller batches swing on their own noise
    'max_batch_shift_pp': 30,   # new arrivals vs the corpus they join
    'max_corpus_shift_pp': 3,   # whole corpus vs what the last run produced
    'max_no_stance_rise_pp': 1.5,  # comments that came back with no stance at all
}


def _gate_bucket(analysis: Any) -> str:
    """'Oppose' / 'Support' / 'other' / 'none' for the quality gate.

    Deliberately not `_stance_bucket`, which answers a different question. That
    one sorts comments for cache-conflict detection and files an empty stance
    list under 'other', alongside comments that raised concerns without taking a
    position. The gate has to tell those apart: "took no position" is a normal
    thing for a comment to do, while "has no stance at all" is what an analysis
    that never ran looks like, and conflating them hides the failure.
    """
    if not isinstance(analysis, dict) or not analysis:
        return 'none'
    stances = analysis.get('stances')
    try:
        items = [] if stances is None else list(stances)
    except TypeError:
        return 'none'
    if not items:
        return 'none'
    text = ' | '.join(str(x) for x in items)
    if 'Position: Oppose' in text:
        return 'Oppose'
    if 'Position: Support' in text:
        return 'Support'
    return 'other'


def stance_shares(analyses: List[Any]) -> Dict[str, float]:
    """Percentage of each bucket ('Oppose'/'Support'/'other'/'none')."""
    counts = collections.Counter(_gate_bucket(a) for a in analyses)
    total = sum(counts.values())
    if not total:
        return {}
    return {bucket: count * 100.0 / total for bucket, count in counts.items()}


def check_batch_quality(analyzed_comments: List[Dict[str, Any]],
                        previous_ids: set,
                        previous_analyses: List[Any],
                        config: Dict[str, Any],
                        published_shares: Optional[Dict[str, float]] = None) -> List[str]:
    """Compare this run against the corpus it is joining; return reasons to stop.

    Every bad publish here has had the same shape: the totals still looked
    plausible, so nothing failed, and the error was only caught by someone
    reading a percentage. In July a duplicate-ID join flipped the largest support
    campaign to oppose and pushed the headline 94% -> 98%. In August an exhausted
    API key left comments unanalysed and dragged it 94% -> 92.2%. Both would have
    tripped one of the checks below.

    Three questions, in order of how early they catch a problem:
      1. Do the comments that arrived this run look anything like the ones
         already here? A batch that is wildly different is either a real event
         worth a human's attention (an organised campaign landing) or a bug.
      2. Did the corpus as a whole move more than new arrivals could explain?
      3. Did the share of comments with no stance jump — i.e. did analysis
         quietly stop working for some of them?
    """
    gate = {**QUALITY_GATE_DEFAULTS, **(config.get('quality_gate') or {})}
    if not gate.get('enabled', True):
        return []

    problems = []
    current_analyses = [c.get('analysis') for c in analyzed_comments]
    current = stance_shares(current_analyses)

    # 1. The new batch against the established corpus.
    batch = [c.get('analysis') for c in analyzed_comments if c.get('id') not in previous_ids]
    if previous_analyses and len(batch) >= gate['min_batch']:
        batch_shares = stance_shares(batch)
        baseline = stance_shares(previous_analyses)
        for bucket in ('Oppose', 'Support'):
            shift = batch_shares.get(bucket, 0.0) - baseline.get(bucket, 0.0)
            if abs(shift) > gate['max_batch_shift_pp']:
                problems.append(
                    f"the {len(batch):,} new comment(s) are {batch_shares.get(bucket, 0.0):.1f}% "
                    f"{bucket} against {baseline.get(bucket, 0.0):.1f}% in the existing "
                    f"{len(previous_analyses):,} ({shift:+.1f} points)")

    # 2/3. The corpus as a whole. Measured against what is actually live where we
    # know it, because the previous parquet is not a trustworthy yardstick: state
    # is pushed to R2 even by a run this gate stopped, so a parquet baseline
    # absorbs the blocked batch and waves the same change through next time. The
    # published figures only move when something is genuinely published.
    baseline = published_shares or stance_shares(previous_analyses)
    since = 'since the last publish' if published_shares else 'since the last run'
    if baseline:
        for bucket in ('Oppose', 'Support'):
            shift = current.get(bucket, 0.0) - baseline.get(bucket, 0.0)
            if abs(shift) > gate['max_corpus_shift_pp']:
                problems.append(
                    f"overall {bucket} moved {baseline.get(bucket, 0.0):.1f}% -> "
                    f"{current.get(bucket, 0.0):.1f}% ({shift:+.1f} points {since})")

        # Analysis quietly failing shows up here before anywhere else.
        rise = current.get('none', 0.0) - baseline.get('none', 0.0)
        if rise > gate['max_no_stance_rise_pp']:
            problems.append(
                f"comments with no stance rose {baseline.get('none', 0.0):.1f}% -> "
                f"{current.get('none', 0.0):.1f}% (+{rise:.1f} points {since}) — "
                f"analysis may be failing")

    return problems


def analyze_single_comment(analyzer, comment, truncate_chars=None):
    """Analyze a single comment (for use in parallel processing).

    On failure, retries once with the stronger fallback model.
    """
    analysis_text = comment['text']
    if truncate_chars and len(analysis_text) > truncate_chars:
        analysis_text = analysis_text[:truncate_chars]

    organization = comment.get('organization', '')
    submitter = comment.get('submitter', '')

    try:
        analysis_result = analyzer.analyze(analysis_text,
                                         comment_id=comment['id'],
                                         organization=organization,
                                         submitter=submitter)
        analysis_result = validate_analysis(analysis_result, comment['text'],
                                           submitter=submitter, organization=organization)
        return {**comment, 'analysis': analysis_result, 'model_used': analyzer.model}

    except LLMCredentialsError:
        # Dead or unfunded key: the fallback model uses the same credentials and
        # would fail identically. Let it out so the run aborts.
        raise
    except Exception as e:
        logger.warning(f"Primary model failed for {comment['id']}: {e}. Trying {FALLBACK_MODEL}...")

    # One retry with stronger model
    try:
        fallback = CommentAnalyzer(model=FALLBACK_MODEL, config_file='analyzer_config.yaml')
        analysis_result = fallback.analyze(analysis_text,
                                          comment_id=comment['id'],
                                          organization=organization,
                                          submitter=submitter)
        analysis_result = validate_analysis(analysis_result, comment['text'],
                                           submitter=submitter, organization=organization)
        logger.info(f"Fallback model succeeded for {comment['id']}")
        return {**comment, 'analysis': analysis_result, 'model_used': FALLBACK_MODEL}

    except LLMCredentialsError:
        raise
    except Exception as e2:
        logger.error(f"Fallback model also failed for {comment['id']}: {e2}")
        return {**comment, 'analysis': None, 'analysis_error': str(e2), 'model_used': analyzer.model}

CHECKPOINT_FILE = '.analysis_checkpoint.jsonl'


def _checkpoint_key(comment: Dict[str, Any]) -> str:
    """Normalized comment text — the stable recovery key. Keying on text (not the
    dedup representative id) makes resume robust: the same comment content recovers
    regardless of which duplicate happened to be chosen as representative this run."""
    return (comment.get('text') or '').strip().lower()


def _load_checkpoint() -> Dict[str, Dict[str, Any]]:
    """Load previously checkpointed analysis results, keyed by normalized text."""
    results = {}
    if os.path.exists(CHECKPOINT_FILE):
        with open(CHECKPOINT_FILE, 'r') as f:
            for line in f:
                try:
                    entry = json.loads(line)
                except json.JSONDecodeError:
                    continue
                key = entry.get('text_key')
                if key:  # skip legacy id-only entries; the parquet snapshot covers those
                    results[key] = entry
        logger.info(f"Loaded {len(results)} results from checkpoint (keyed by text)")
    return results


def _append_checkpoint(results: List[Dict[str, Any]]):
    """Append batch results to checkpoint file, keyed by normalized text."""
    with open(CHECKPOINT_FILE, 'a') as f:
        for r in results:
            f.write(json.dumps({
                'text_key': _checkpoint_key(r),
                'id': r['id'],
                'analysis': r.get('analysis'),
                'analysis_error': r.get('analysis_error'),
                # Persist which model produced this. Without it the value is lost
                # on every checkpoint restore, the parquet ends up with no
                # model_used column at all, and the report footer falls back to
                # 'unknown' -- masked until now by runs passing --model by hand.
                'model_used': r.get('model_used'),
            }) + '\n')


def analyze_comments_parallel(comments: List[Dict[str, Any]], model: str = "gemini-2.0-flash", truncate_chars: Optional[int] = None, max_workers: int = 8, batch_size: int = 50, output_file: Optional[str] = None, snapshot_every: int = 5) -> List[Dict[str, Any]]:
    """Analyze comments using parallel processing for much faster LLM calls."""
    logger.info(f"Analyzing {len(comments)} comments with {model}")
    logger.info(f"Using {max_workers} parallel workers, batch size {batch_size}")
    if truncate_chars:
        logger.info(f"Truncating text to {truncate_chars} characters for LLM analysis")

    # Load checkpoint to skip already-analyzed comments
    checkpoint = _load_checkpoint()
    already_done = []
    still_needed = []
    for comment in comments:
        key = _checkpoint_key(comment)
        if key in checkpoint:
            cp = checkpoint[key]
            comment['analysis'] = cp.get('analysis')
            if cp.get('model_used'):
                comment['model_used'] = cp['model_used']
            if cp.get('analysis_error'):
                comment['analysis_error'] = cp['analysis_error']
            already_done.append(comment)
        else:
            still_needed.append(comment)

    if already_done:
        logger.info(f"Recovered {len(already_done)} results from checkpoint, {len(still_needed)} remaining")

    analyzed_comments = list(already_done)
    total_comments = len(still_needed)

    if total_comments == 0:
        logger.info("All comments already analyzed (from checkpoint)")
        return analyzed_comments

    # Create overall progress bar
    with tqdm(total=total_comments, desc="Analyzing comments", unit="comment") as overall_pbar:
        # Process in batches to avoid overwhelming the API
        for batch_start in range(0, len(still_needed), batch_size):
            batch_end = min(batch_start + batch_size, len(still_needed))
            batch_comments = still_needed[batch_start:batch_end]

            # Use ThreadPoolExecutor for parallel API calls
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                # Create analyzer for each worker (thread-safe)
                def create_analyzer():
                    # Use analyzer_config.json from current directory
                    return CommentAnalyzer(model=model, config_file='analyzer_config.yaml')

                # Submit all comments in this batch
                future_to_comment = {}
                for comment in batch_comments:
                    analyzer = create_analyzer()
                    future = executor.submit(analyze_single_comment, analyzer, comment, truncate_chars)
                    future_to_comment[future] = comment

                # Collect results as they complete
                batch_results = []
                try:
                    for future in as_completed(future_to_comment):
                        try:
                            result = future.result()
                        except LLMCredentialsError as e:
                            # Every remaining comment would fail the same way. Keep
                            # what this batch already produced, checkpoint it, and
                            # abort — this needs a human, not a retry.
                            for f in future_to_comment:
                                f.cancel()
                            if batch_results:
                                _append_checkpoint(batch_results)
                            logger.error(
                                "LLM credentials rejected (key invalid or out of credit): %s", e)
                            logger.error(
                                "Aborting after %d comments analyzed this run; everything "
                                "already analyzed is checkpointed and will be reused.",
                                len(analyzed_comments) + len(batch_results))
                            raise
                        batch_results.append(result)
                        overall_pbar.update(1)  # Update overall progress bar
                except KeyboardInterrupt:
                    # Wraps the WHOLE loop, not just future.result(): Ctrl-C almost
                    # always lands while as_completed() is blocked waiting for the
                    # next future to finish, not during the near-instant
                    # future.result() call once one already has -- catching it only
                    # around future.result() (as a previous version of this handler
                    # did) meant it was bypassed in the common case, silently
                    # skipping the checkpoint below. Cancel whatever hasn't started
                    # yet so we don't wait on the full batch; in-flight API calls are
                    # left to finish rather than killed mid-request. Checkpoint what
                    # completed so the next run resumes from here instead of redoing it.
                    for f in future_to_comment:
                        f.cancel()
                    if batch_results:
                        _append_checkpoint(batch_results)
                    logger.warning(
                        "Interrupted (Ctrl-C). Checkpointed %d comment(s) analyzed "
                        "this run (%d total so far); re-run to resume from here.",
                        len(batch_results), len(analyzed_comments) + len(batch_results))
                    raise

                # Maintain original order within batch
                comment_id_to_result = {result['id']: result for result in batch_results}
                ordered_results = [comment_id_to_result[comment['id']] for comment in batch_comments]
                analyzed_comments.extend(ordered_results)

                # Save checkpoint after each batch
                _append_checkpoint(ordered_results)

                # Log running progress and periodically write an inspectable parquet
                # snapshot so results can be viewed / the report regenerated mid-run.
                batch_num = batch_start // batch_size + 1
                done = len(analyzed_comments)
                logger.info(f"Batch {batch_num}: {done}/{len(comments)} analyzed so far")
                # Write to a SEPARATE inspection file — never the output parquet, which
                # is also the cross-run reuse source and must not be clobbered mid-run.
                if output_file and batch_num % snapshot_every == 0:
                    snapshot_file = output_file.replace('.parquet', '.inprogress.parquet')
                    try:
                        save_results(analyzed_comments, snapshot_file, force=True)
                        logger.info(f"Snapshot written: {done} comments -> {snapshot_file}")
                    except Exception as e:
                        logger.warning(f"Snapshot write failed: {e}")

                # Brief pause between batches to be respectful to API
                if batch_end < len(still_needed):
                    time.sleep(0.1)

    logger.info(f"Completed analysis of {len(analyzed_comments)} comments")
    return analyzed_comments

def analyze_comments(comments: List[Dict[str, Any]], model: str = "gemini-2.0-flash", truncate_chars: Optional[int] = None, parallel: bool = True) -> List[Dict[str, Any]]:
    """Analyze comments using the LLM with optional parallel processing."""
    if parallel and len(comments) > 5:
        # Use parallel processing for better performance
        return analyze_comments_parallel(comments, model, truncate_chars)
    else:
        # Fall back to sequential processing for small batches or if parallel is disabled
        logger.info(f"Analyzing {len(comments)} comments with {model} (sequential)")
        if truncate_chars:
            logger.info(f"Truncating text to {truncate_chars} characters for LLM analysis")
        
        # Initialize analyzer using configuration file from current directory
        analyzer = CommentAnalyzer(model=model, config_file='analyzer_config.yaml')
        
        analyzed_comments = []
        
        # Use tqdm for progress bar
        for comment in tqdm(comments, desc="Analyzing comments", unit="comment"):
            result = analyze_single_comment(analyzer, comment, truncate_chars)
            analyzed_comments.append(result)
        
        return analyzed_comments

# Regulations.gov submitters often put a short stub in the comment body
# ("See attached file(s)", "[DRAFT] ...") and the real letter in an attachment.
_CAMPAIGN_STUB_RE = re.compile(r'^\s*(\[draft\]\s*)?(please\s+)?see\s+(the\s+)?attach', re.I)


def _campaign_label_text(comment: Dict[str, Any]) -> str:
    """Text that best represents a campaign member for its display label.

    Prefer the comment body, but fall back to the attachment when the body is an
    explicit "see attached" stub or too short to be meaningful — that attachment
    is the text that actually got clustered, so labeling by the body alone would
    show the campaign as "See attached file(s)".
    """
    body = (comment.get('comment_text', '') or '').strip()
    att = (comment.get('attachment_text', '') or '').strip()
    if att and (_CAMPAIGN_STUB_RE.match(body) or len(body.split()) < 12):
        return att
    return body or att


def _resolve_cluster_overlaps(comments: List[Dict[str, Any]], clusters: List[List[int]],
                              minhashes: Dict[int, Any], lsa_k: int = 200,
                              jaccard_tie: float = 0.05) -> Dict[int, int]:
    """Opt-in helper for detect_campaigns(): {comment index -> index into `clusters`}
    for every comment the raw MinHash clustering put in several clusters.

    The word-for-word measure that defines a campaign decides first: a comment goes
    to the cluster whose canonical text it matches best by 5-gram Jaccard. Only
    when two or more clusters are within `jaccard_tie` of the best is latent-
    semantic similarity (lsa_similarity.py) asked to break the tie, by closeness to
    each cluster's centre; if that cannot decide either (comment too poorly
    represented, exact tie, or too little text to fit a subspace) the last tied
    cluster wins, which is the default rule restricted to the genuine candidates.

    LSA is deliberately not the first judge: measured against the Jaccard it was
    about as likely to pick a clearly worse-matching cluster as a better one.
    """
    from collections import Counter, defaultdict
    if not clusters:
        return {}
    clusters_of = defaultdict(list)
    for ci, c in enumerate(clusters):
        for i in c:
            clusters_of[i].append(ci)
    ambiguous = [i for i, cs in clusters_of.items() if len(cs) > 1]
    if not ambiguous:
        return {}

    from campaign_similarity import make_campaign_minhash
    canon_mh = []
    for c in clusters:
        # Same canonical rule as detect_campaigns, but over members in index order so a
        # tie between equally common texts always resolves the same way (cluster order
        # out of the LSH query is not stable between runs).
        counts = Counter(_campaign_label_text(comments[i]) for i in sorted(c))
        canon_mh.append(make_campaign_minhash(counts.most_common(1)[0][0]) if counts else None)

    owner: Dict[int, int] = {}
    near: Dict[int, List[int]] = {}
    for i in ambiguous:
        jac = {ci: (minhashes[i].jaccard(canon_mh[ci]) if canon_mh[ci] is not None else 0.0)
               for ci in clusters_of[i]}
        best = max(jac.values())
        tied = [ci for ci in clusters_of[i] if jac[ci] >= best - jaccard_tie]
        if len(tied) == 1:
            owner[i] = tied[0]
        else:
            near[i] = tied
    by_jaccard, n_ties = len(owner), len(near)

    by_lsa = 0
    if near:
        decided = {}
        try:
            import lsa_similarity as lsa
            members = sorted({i for c in clusters for i in c})
            row = {i: r for r, i in enumerate(members)}
            U, q = lsa.embed_texts([comments[i].get('text', '') or '' for i in members], k=lsa_k)
            picked = lsa.resolve_overlaps(U, q, [[row[i] for i in c] for c in clusters],
                                          candidates={row[i]: cs for i, cs in near.items()})
            decided = {members[r]: ci for r, ci in picked.items()}
        except ValueError as e:
            logger.warning(f"LSA tie-break skipped (could not fit a latent-semantic subspace: {e}); "
                           f"near-ties keep the last-cluster-wins rule")
        by_lsa = len(decided)
        for i, cs in near.items():
            owner[i] = decided.get(i, max(cs))
    logger.info(f"Overlap resolution: {len(ambiguous)} multi-cluster comment(s): {by_jaccard} decided by word-for-word "
                f"similarity, {n_ties} near-ties ({by_lsa} broken by LSA, {n_ties - by_lsa} left to last-cluster-wins)")
    return owner


def detect_campaigns(comments: List[Dict[str, Any]], threshold: float = 0.45, min_campaign_size: int = 5, min_chars: int = 100,
                     resolve_overlaps: bool = False, lsa_k: int = 200) -> List[Dict[str, Any]]:
    """Detect form letter campaigns using MinHash LSH on 5-gram Jaccard similarity.

    Assigns campaign_id and campaign_size to each comment. Comments not in any
    campaign get campaign_id=None. `min_chars` is the minimum normalized-text
    length for a comment to be eligible for a campaign (config: campaigns.min_chars).

    By default a comment that falls in more than one raw cluster is given to
    whichever cluster is processed last (the smaller one, since clusters are sorted
    by size). `campaign_size` is the number of comments the campaign really ends up
    with, so it can be below `min_campaign_size`. `resolve_overlaps` (config:
    campaigns.resolve_overlaps, default off) instead gives such a comment to the
    cluster whose canonical text it matches best word-for-word, and uses latent-
    semantic similarity (lsa_similarity.py, `lsa_k` dimensions) only to break
    near-ties. campaign_id is unchanged either way: it is still derived from the
    cluster's canonical text. See _resolve_cluster_overlaps().
    """
    from datasketch import MinHash, MinHashLSH

    logger.info(f"Detecting form letter campaigns (threshold={threshold}, min_size={min_campaign_size})")

    NUM_PERM = 128
    lsh = MinHashLSH(threshold=threshold, num_perm=NUM_PERM)
    minhashes = {}
    idx_to_comment = {}

    def normalize(text):
        text = re.sub(r'[^a-z0-9 ]', '', text.lower())
        return re.sub(r'\s+', ' ', text).strip()

    # A form letter has to have real substance. Short generic one-liners
    # ("I am writing to strongly oppose this OMB regulation.", "Keep politics out
    # of science.") get written independently by many people and are not a
    # coordinated campaign, so a comment needs at least `min_chars` characters of
    # normalized text (body + attachment) to be eligible to join a campaign.

    # Build MinHash signatures from 5-grams
    for i, comment in enumerate(comments):
        text = normalize(comment.get('text', '') or '')
        words = text.split()
        if len(words) < 5 or len(text) < min_chars:
            continue

        shingles = set(tuple(words[j:j+5]) for j in range(len(words) - 4))
        m = MinHash(num_perm=NUM_PERM)
        for s in shingles:
            m.update(' '.join(s).encode('utf-8'))

        minhashes[i] = m
        idx_to_comment[i] = comment
        try:
            lsh.insert(str(i), m)
        except ValueError:
            pass  # duplicate minhash

    logger.info(f"Built MinHash signatures for {len(minhashes)} comments")

    # Query to find clusters
    visited = set()
    campaigns = []

    for idx, m in minhashes.items():
        if idx in visited:
            continue
        result = lsh.query(m)
        cluster = [int(r) for r in result]
        for c in cluster:
            visited.add(c)
        if len(cluster) >= min_campaign_size:
            campaigns.append(cluster)

    campaigns.sort(key=len, reverse=True)
    logger.info(f"Found {len(campaigns)} campaigns with {min_campaign_size}+ members")

    # Opt-in: comment index -> index (in `campaigns`) of the cluster it should
    # belong to, for comments the raw clustering put in more than one. Empty by
    # default, which leaves every line below behaving exactly as it always has.
    overlap_owner = _resolve_cluster_overlaps(comments, campaigns, minhashes, lsa_k) if resolve_overlaps else {}

    # Build lookup: comment index -> campaign info
    idx_to_campaign = {}
    seen_ids = {}
    for ci, cluster in enumerate(campaigns):
        # Label the campaign by the most common substantive member text — the
        # attachment when the body is just a "see attached" stub (see
        # _campaign_label_text), so it isn't shown as "See attached file(s)".
        from collections import Counter
        text_counts = Counter()
        for idx in cluster:
            text_counts[_campaign_label_text(comments[idx])] += 1
        canonical_text = text_counts.most_common(1)[0][0] if text_counts else ''

        # campaign_id is derived from the canonical text itself, not from
        # position in this run's size-sorted list. A plain enumerate() index
        # meant "campaign 13" pointed at a DIFFERENT cluster every time the
        # docket grew and sort order shifted — harmless for the report (which
        # re-derives its own by-size campaign_rank fresh every generate_report.py
        # run and never persists a raw campaign_id across runs), but it broke
        # every other use of the number: the --export-csv `campaign_id` column
        # is meaningless to compare across two days' exports, and "campaign 13"
        # meant something different in every conversation about this pipeline.
        # Hashing the (normalized) canonical text instead makes the ID a
        # property of the campaign's content, so it only changes if the
        # majority-vote canonical text itself changes. Truncated to 48 bits
        # (12 hex digits) so it round-trips through JS's 53-bit-safe integers
        # in generate_report.py's embedded JSON.
        campaign_id = int(hashlib.sha1(normalize(canonical_text).encode('utf-8')).hexdigest()[:12], 16)
        if seen_ids.setdefault(campaign_id, normalize(canonical_text)) != normalize(canonical_text):
            logger.warning(f"campaign_id hash collision between two different canonical "
                            f"texts (1-in-281-trillion event) — this run's numbering may "
                            f"be unstable until the campaigns' texts diverge further")

        for idx in cluster:
            if overlap_owner.get(idx, ci) != ci:
                continue   # resolved to a different cluster (opt-in only)
            idx_to_campaign[idx] = {
                'campaign_id': campaign_id,
                'campaign_canonical': canonical_text,
            }

    # len(cluster) counts members that ended up in another cluster, so the raw
    # figure overstates a campaign; store what it actually holds.
    final_sizes = collections.Counter(info['campaign_id'] for info in idx_to_campaign.values())
    for info in idx_to_campaign.values():
        info['campaign_size'] = final_sizes[info['campaign_id']]

    if resolve_overlaps:
        small = sum(1 for n in final_sizes.values() if n < min_campaign_size)
        logger.info(f"Overlap resolution: {len(overlap_owner)} multi-cluster comment(s) placed; "
                    f"{len(final_sizes)} campaigns remain")
        if small:
            logger.warning(f"{small} campaign(s) now hold fewer than {min_campaign_size} comments after overlap resolution")

    # Apply to comments
    total_in_campaigns = 0
    for i, comment in enumerate(comments):
        if i in idx_to_campaign:
            comment['campaign_id'] = idx_to_campaign[i]['campaign_id']
            comment['campaign_size'] = idx_to_campaign[i]['campaign_size']
            comment['campaign_canonical'] = idx_to_campaign[i]['campaign_canonical']
            total_in_campaigns += 1
        else:
            comment['campaign_id'] = None
            comment['campaign_size'] = None
            comment['campaign_canonical'] = None

    logger.info(f"Tagged {total_in_campaigns} comments across {len(campaigns)} campaigns")
    logger.info(f"Remaining unique comments: {len(comments) - total_in_campaigns}")

    return comments


def sweep_orphans_into_campaigns(comments: List[Dict[str, Any]],
                                  threshold: float = 0.75, min_chars: int = 100,
                                  min_canon_shingles: int = 30) -> List[Dict[str, Any]]:
    """Second pass: fold a comment detect_campaigns() missed into a campaign it
    ALREADY found, when the comment shares enough of that campaign's template
    ANYWHERE in its text — even though the whole comment doesn't match closely
    enough for detect_campaigns() itself to have caught it.

    detect_campaigns() measures whole-document Jaccard similarity, which dilutes
    as a comment adds more of the writer's own reasoning around the shared
    template: the more someone personalizes a form letter, the LESS likely they
    are to be counted as part of it, which is backwards from what a campaign
    detector should do. Confirmed on USBC-2026-0628: one campaign family showed
    208 members across 9 variants, but 151 more comments used the exact same
    "My name is X, I am a citizen of the United States..." template and were
    sitting uncounted, every one of them longer than the shortest already-
    detected member.

    Measured with an overlap coefficient (shared 5-gram shingles over the
    SMALLER side's shingle count) instead of Jaccard, over the WHOLE text, so a
    long personalized comment is not penalized for its own extra content. An
    earlier version of this restricted the comparison to each text's opening,
    on the assumption personalization comes after the shared template. Checked
    that assumption against real data and it was wrong in both directions: it
    missed a comment (USBC-2026-0628-0073) that opened with its own preamble
    ("Thank you for the opportunity to comment...") before an otherwise 99%
    verbatim copy of a campaign's template, and it produced false positives —
    three genuinely independent letters (USBC-2026-0628-7341/-3726/-6245, each
    with its own distinct reasoning and structure) got swept into a campaign
    they don't belong to on nothing but a shared formal salutation ("To the
    U.S. Census Bureau, I am writing to comment on the proposed rule... (Docket
    No....)") that independent writers converge on for reasons that have
    nothing to do with coordination. Whole-text comparison gets both right:
    0.99 for the first (real match, wherever the shared text sits) and
    0.14-0.32 for the three false positives (correctly below threshold once
    the rest of each letter, which shares nothing, is actually counted).

    Whole-text overlap alone is still not enough, though: it's vulnerable to a
    SHORT canonical, because the overlap coefficient divides by the SMALLER
    side's shingle count — if that's the campaign's own tiny shingle set, a
    single shared phrase can cover all or most of it regardless of the rest of
    an unrelated, much longer letter. Found on all three regulations once this
    was checked against real text, not just scores: USBC-2026-0628 campaign
    "I am unequivocally opposed to the proposed rule: [official title]" (24
    words, mostly the docket's own rule name) swept in 42 unrelated letters
    including two comment-period-extension requests that aren't even opposition
    stances. Worse on DOJ-OAG-2026-0001: a campaign whose ENTIRE canonical was
    the six-word slogan "No one is above the law" scored a PERFECT 1.000
    against an unrelated 18,277-character organizational comment letter that
    happened to include that common phrase once — because with only 2 shingles
    of "canonical" to match, matching that phrase IS matching the whole
    campaign. Two such slogan-campaigns alone swept in 1,098 unrelated comments
    on DOJ. This can't be fixed by raising the threshold; a campaign built
    entirely from a common phrase hits 1.0 no matter how high the bar is.

    Fixed two ways, both validated against hand-read comment text (not just
    scores) on all three regulations:
      1. Shared shingles are weighted by inverse document frequency (rarer
         across the pool of orphans + campaign canonicals counts for more), so
         a campaign built partly from boilerplate that's common docket-wide
         (like the proposed rule's own official title) doesn't get free credit
         for it — this is what the original USBC/OMB investigation called
         "whole-text overlap," refined to not reward shared *common* text.
      2. A campaign is only eligible as a sweep target if its canonical has at
         least `min_canon_shingles` shingles (default 30, ~34 words) — because
         IDF-weighting can't save a campaign whose ENTIRE identity is a short,
         common phrase (fix #1 downweights the shared phrase, but if that
         phrase is ~all the campaign has, the weighted overlap is still ~100%
         of the campaign's own weight). The floor is not tuned to any one
         regulation: every hand-confirmed FALSE positive campaign across all
         three regs had well under 30 shingles (2-23), and every hand-confirmed
         TRUE campaign had 34+; there was no case in between to split on.
    Net effect measured on real text: USBC-2026-0628 swept drops 256->201 (the
    citizen-template fix keeps 139 of its 143 recovered members; the 4 lost
    were right at the old threshold and are the kind of "hard to find" miss
    preferred over a false positive); DOJ-OAG-2026-0001 drops 1,660->660 with
    the slogan false positives at 0; omb-financial-assistance drops 3,627->2,909
    (a marginal NASA-opposition campaign with generic-phrase bycatch is
    excluded by the floor; the two largest legitimate campaigns, 1,619 and 437
    members, are untouched and clean at their lowest scores).

    Deliberately additive only: it can never create a new campaign or move a
    comment that is already in one, so it cannot change anything
    detect_campaigns() itself decided — only add orphans to a campaign that
    already exists. That keeps this safe to run on every regulation without
    re-validating every existing campaign's membership, not just the one this
    was built for.
    """

    def normalize(text):
        text = re.sub(r'[^a-z0-9 ]', '', (text or '').lower())
        return re.sub(r'\s+', ' ', text).strip()

    def all_shingles(text):
        words = normalize(text).split()
        if len(words) < 5:
            return None
        return {tuple(words[j:j + 5]) for j in range(len(words) - 4)}

    # One representative shingle set per campaign already found, from its
    # canonical text (the same text the report already labels the campaign
    # by) — excluding campaigns whose canonical is too short/generic to be a
    # safe sweep target (see docstring point 2).
    campaign_shingles = {}
    campaign_canonical = {}
    for c in comments:
        cid = c.get('campaign_id')
        if cid is None or cid in campaign_shingles:
            continue
        canonical = c.get('campaign_canonical') or ''
        shingles = all_shingles(canonical)
        if shingles and len(shingles) >= min_canon_shingles:
            campaign_shingles[cid] = shingles
            campaign_canonical[cid] = canonical

    orphans = []
    for c in comments:
        if c.get('campaign_id') is not None:
            continue
        text = c.get('text', '') or ''
        if len(normalize(text)) < min_chars:
            continue
        shingles = all_shingles(text)
        if shingles:
            orphans.append((c, shingles))

    # Document frequency over the pool actually being matched (orphans +
    # campaign canonicals), so a shingle common to this docket — e.g. its own
    # official rule title — is downweighted without needing per-regulation
    # tuning (see docstring point 1).
    doc_freq = collections.Counter()
    for _, shingles in orphans:
        for s in shingles:
            doc_freq[s] += 1
    for shingles in campaign_shingles.values():
        for s in shingles:
            doc_freq[s] += 1

    n_docs = len(orphans) + len(campaign_shingles)

    def idf(shingle):
        return math.log((n_docs + 1) / (doc_freq[shingle] + 1)) + 1.0

    campaign_idf = {}
    campaign_weight = {}
    for cid, shingles in campaign_shingles.items():
        weights = {s: idf(s) for s in shingles}
        campaign_idf[cid] = weights
        campaign_weight[cid] = sum(weights.values())

    # Inverted index (shingle -> campaigns containing it) so each orphan is
    # only scored against campaigns it could plausibly match, not all of them
    # — this is what keeps a 100k+-orphan regulation like omb-financial-
    # assistance tractable.
    inverted_index: Dict[Any, List[Any]] = {}
    for cid, shingles in campaign_shingles.items():
        for s in shingles:
            inverted_index.setdefault(s, []).append(cid)

    swept = 0
    for c, shingles in orphans:
        candidate_cids = set()
        for s in shingles:
            candidate_cids.update(inverted_index.get(s, ()))
        if not candidate_cids:
            continue
        orphan_weight = sum(idf(s) for s in shingles)
        best_cid, best_score = None, 0.0
        for cid in candidate_cids:
            camp_shingles = campaign_shingles[cid]
            shared = shingles & camp_shingles
            shared_weight = sum(campaign_idf[cid][s] for s in shared)
            denom = min(orphan_weight, campaign_weight[cid])
            if denom <= 0:
                continue
            score = shared_weight / denom
            if score > best_score:
                best_cid, best_score = cid, score
        if best_cid is not None and best_score >= threshold:
            c['campaign_id'] = best_cid
            c['campaign_canonical'] = campaign_canonical[best_cid]
            swept += 1

    if swept:
        sizes = collections.Counter(c.get('campaign_id') for c in comments if c.get('campaign_id') is not None)
        for c in comments:
            if c.get('campaign_id') is not None:
                c['campaign_size'] = sizes[c['campaign_id']]

    logger.info(f"Swept {swept} personalized/orphaned comment(s) into an existing "
                f"campaign by IDF-weighted whole-text overlap (threshold={threshold}, "
                f"min_canon_shingles={min_canon_shingles})")
    return comments


def cluster_families(comments: List[Dict[str, Any]], threshold: float = 0.3) -> List[Dict[str, Any]]:
    """Cluster campaigns into letter families using MinHash LSH on 5-gram Jaccard similarity.

    Re-clusters from scratch each run so new campaigns are absorbed or form new families.
    Family ID = campaign_id of the largest campaign in the family (stable representative).
    """
    from datasketch import MinHash, MinHashLSH

    NUM_PERM = 128

    # Build per-campaign data
    campaign_data = {}
    for c in comments:
        cid = c.get('campaign_id')
        if cid is None:
            continue
        if cid not in campaign_data:
            canonical = c.get('campaign_canonical')
            campaign_data[cid] = {'size': 0, 'canonical': canonical if isinstance(canonical, str) else ''}
        campaign_data[cid]['size'] += 1

    if not campaign_data:
        for c in comments:
            c['family_id'] = None
            c['family_label'] = None
        return comments

    def normalize(text):
        return re.sub(r'[^a-z0-9 ]', '', text.lower()).strip()

    def make_minhash(text):
        words = normalize(text).split()
        m = MinHash(num_perm=NUM_PERM)
        for shingle in (tuple(words[j:j+5]) for j in range(max(1, len(words) - 4))):
            m.update(' '.join(shingle).encode('utf-8'))
        return m

    cids = list(campaign_data.keys())
    minhashes = {cid: make_minhash(campaign_data[cid]['canonical']) for cid in cids}

    lsh = MinHashLSH(threshold=threshold, num_perm=NUM_PERM)
    for cid, m in minhashes.items():
        try:
            lsh.insert(str(cid), m)
        except ValueError:
            pass

    # Union-find using LSH queries
    parent = {cid: cid for cid in cids}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(x, y):
        px, py = find(x), find(y)
        if px != py:
            parent[px] = py

    for cid, m in minhashes.items():
        for match in lsh.query(m):
            union(cid, float(match))

    # Build families: family_id = campaign_id of largest member
    families = {}
    for cid in cids:
        root = find(cid)
        if root not in families:
            families[root] = []
        families[root].append(cid)

    family_rep = {}
    for root, members in families.items():
        rep = max(members, key=lambda cid: campaign_data[cid]['size'])
        label_words = normalize(campaign_data[rep]['canonical']).split()
        label = ' '.join(label_words[:8]) if label_words else f'campaign-{rep}'
        family_rep[root] = {'family_id': rep, 'family_label': label}

    cid_to_family = {cid: family_rep[find(cid)] for cid in cids}

    logger.info(f"Clustered {len(cids)} campaigns into {len(families)} letter families")

    for c in comments:
        cid = c.get('campaign_id')
        if cid is not None and cid in cid_to_family:
            c['family_id'] = cid_to_family[cid]['family_id']
            c['family_label'] = cid_to_family[cid]['family_label']
        else:
            c['family_id'] = None
            c['family_label'] = None

    return comments


def cluster_letters(comments: List[Dict[str, Any]], threshold: float = 0.9, lsa_k: int = 200) -> List[Dict[str, Any]]:
    """Opt-in (config: campaigns.letters): group campaigns that are really the same
    letter, by latent-semantic similarity, and tag every member with `letter_id` and
    `letter_label` (None for comments outside a campaign).

    MinHash splits one letter into several campaigns whenever its variants differ
    enough word-for-word (a different opening, a personalised paragraph), which can
    leave many campaigns that are near-twins of a bigger one. This measures each
    campaign's centre in a TF-IDF + SVD subspace (lsa_similarity.py,
    quality-weighted so poorly-represented comments count for less) and merges
    centres whose cosine is at least `threshold` by AVERAGE linkage, so a chain
    A~B~C cannot pull an unrelated A and C together the way cluster_families()'s
    union-find does.

    It only reads campaign_id / campaign_canonical and adds two fields: it never
    changes campaign or family membership. letter_id is the campaign_id of the
    letter's largest campaign (ties: the smaller id), like family_id.
    """
    from collections import Counter
    import numpy as np

    for c in comments:
        c['letter_id'] = None
        c['letter_label'] = None
    members = [i for i, c in enumerate(comments) if c.get('campaign_id') is not None]
    if not members:
        return comments

    import lsa_similarity as lsa
    try:
        U, q = lsa.embed_texts([comments[i].get('text', '') or '' for i in members], k=lsa_k)
    except ValueError as e:
        logger.warning(f"Letter grouping skipped (could not fit a latent-semantic subspace: {e})")
        return comments

    cids = np.array([comments[i]['campaign_id'] for i in members], dtype=object)
    centres = lsa.group_centroids(U, cids, weights=q)
    order = list(centres)
    labels = lsa.group_by_similarity(np.stack([centres[c] for c in order]), threshold)
    group_of = dict(zip(order, labels.tolist()))

    size = Counter(cids.tolist())
    rep = {}
    for cid in order:
        g = group_of[cid]
        if g not in rep or (size[cid], -cid) > (size[rep[g]], -rep[g]):
            rep[g] = cid
    canonical = {}
    for i in members:
        canonical.setdefault(comments[i]['campaign_id'], comments[i].get('campaign_canonical') or '')
    letter_label = {}
    for g, cid in rep.items():
        words = lsa.normalize_text(canonical.get(cid, '')).split()
        letter_label[g] = ' '.join(words[:8]) if words else f'campaign-{cid}'

    for i in members:
        g = group_of[comments[i]['campaign_id']]
        comments[i]['letter_id'] = rep[g]
        comments[i]['letter_label'] = letter_label[g]

    logger.info(f"Grouped {len(order)} campaigns into {len(rep)} distinct letters "
                f"(centre cosine >= {threshold}, k={lsa_k})")
    return comments


def save_results(analyzed_comments: List[Dict[str, Any]], output_file: str, force: bool = False):
    """Save analyzed comments to Parquet file.

    Guards against silently destroying a large canonical parquet: if the file
    already exists with substantially more rows than we're about to write, back
    it up to <file>.bak and refuse unless force=True. This is the safety net that
    a stray `--sample`/`--reprocess` (or any bug) would otherwise blow past.
    """
    logger.info(f"Saving {len(analyzed_comments)} analyzed comments to {output_file}")
    df = pd.DataFrame(analyzed_comments)

    if os.path.exists(output_file) and not force:
        # Row count from the parquet footer, NOT read_parquet(columns=[]) — that
        # returns a frame with zero COLUMNS *and* zero rows, so `existing` was
        # always 0 and this guard never once fired. Reading the footer is also
        # free, where materialising a column of 167k rows is not.
        try:
            import pyarrow.parquet as pq
            existing = pq.ParquetFile(output_file).metadata.num_rows
        except Exception:
            existing = 0
        if existing > 100 and len(df) < existing * 0.5:
            bak = output_file + '.bak'
            import shutil
            shutil.copy2(output_file, bak)
            raise SystemExit(
                f"REFUSING to overwrite {output_file} ({existing} rows) with only "
                f"{len(df)} rows — this looks like an accidental shrink. Backed up "
                f"the existing file to {bak}. Re-run with --force if you really mean it.")

    # The number submitted rides along in the file's metadata (columns and rows are
    # untouched). Read the previous file's value first: it is what survives a run
    # whose refresh failed.
    import pyarrow as pa
    import pyarrow.parquet as pq
    received = comments_received.load(Path('.'), output_file)
    pq.write_table(comments_received.embed(pa.Table.from_pandas(df, preserve_index=False), received),
                   output_file, compression='snappy')
    logger.info(f"✅ Saved results to {output_file}")


def published_baseline(path: str = 'data_changelog.json') -> Dict[str, float]:
    """Stance shares as of the last publish, or {} if none were recorded.

    `data_changelog.json` is the one artifact that marks a publish: the pipeline
    rewrites it when the corpus grows, and the workflow commits it only on the
    run that actually deploys. So the committed copy — which is what a fresh CI
    checkout reads — describes the figures that are live on the site right now.

    That makes it a better yardstick for the quality gate than the previous
    parquet. State is pushed to R2 even by a run the gate stopped, so a parquet
    baseline quietly absorbs the very batch that was blocked, and the second run
    of a bad change sails through. These figures only move when something is
    genuinely published.
    """
    if not os.path.exists(path):
        return {}
    try:
        with open(path) as f:
            state = json.load(f)
    except Exception as e:
        logger.warning(f"Could not read {path} for the published baseline ({e})")
        return {}
    shares = state.get('last_shares')
    return shares if isinstance(shares, dict) else {}


def record_data_changelog(total_comments: int, path: str = 'data_changelog.json',
                          shares: Optional[Dict[str, float]] = None) -> None:
    """Append a dated 'data updated' entry to data_changelog.json when the comment
    count grows, so the report's Changelog reflects new comments automatically.

    Manual/methodology notes live in analyzer_config.yaml (`changelog:`); this file
    holds only the auto-generated data-update entries (newest first). The report
    merges both. Re-running with no new comments is a no-op.

    The automated workflow (.github/workflows/update-regulation.yml) runs the
    pipeline — and therefore this function — on every ingest run, several times
    a day, but only *commits* the resulting data_changelog.json on the once-daily
    publish run; intermediate runs' local edits are discarded uncommitted. So the
    "last entry" this always diffs against is whatever was last committed (the
    previous publish), and in practice one entry lands in git per day.
    """
    from datetime import date
    state = {'last_total': None, 'entries': []}
    if os.path.exists(path):
        try:
            with open(path) as f:
                state = json.load(f)
        except Exception as e:
            logger.warning(f"Could not read {path} ({e}); starting a fresh changelog")
            state = {'last_total': None, 'entries': []}

    last = state.get('last_total')
    entries = state.get('entries') or []
    today = date.today().isoformat()

    if last is None:
        entries.insert(0, {'date': today,
                           'note': f'Published analysis of {total_comments:,} public comments.'})
    elif total_comments > last:
        delta = total_comments - last
        entries.insert(0, {'date': today,
                           'note': f'Updated to {total_comments:,} comments (+{delta:,} new).'})
    else:
        return  # no new comments — don't record anything

    # `shares` rides along with the entry rather than being written on every run:
    # a dirty changelog is the workflow's signal that something is unpublished, so
    # touching this file when nothing grew would make every run look publishable.
    # Writing it here means the recorded figures move exactly when a publish does.
    payload = {'last_total': total_comments, 'entries': entries}
    recorded = shares if shares else state.get('last_shares')
    if recorded:
        payload['last_shares'] = {k: round(v, 3) for k, v in recorded.items()}
    with open(path, 'w') as f:
        json.dump(payload, f, indent=2)
    logger.info(f"Recorded data-changelog entry ({total_comments:,} comments)")


def get_db_connection():
    """Get PostgreSQL database connection."""
    db_url = os.getenv('DATABASE_URL')
    if not db_url:
        logger.warning("DATABASE_URL not found in environment")
        return None
    
    try:
        conn = psycopg2.connect(db_url, cursor_factory=RealDictCursor)
        return conn
    except Exception as e:
        logger.error(f"Failed to connect to database: {e}")
        return None

def check_database_status(regulation_name: str):
    """Check database status and get user confirmation for deletion if needed."""
    conn = get_db_connection()
    if not conn:
        return True  # If no database, proceed without checking
    
    try:
        cursor = conn.cursor()
        
        # Try to query the comments table directly
        try:
            cursor.execute("SELECT COUNT(*) FROM comments WHERE regulation_name = %s", (regulation_name,))
            result = cursor.fetchone()
            existing_count = result['count'] if result else 0
            
            if existing_count > 0:
                logger.info(f"🗄️  Found {existing_count} existing records for regulation: {regulation_name}")
                response = input(f"Delete {existing_count} existing records and proceed? (y/N): ")
                if not response.lower().startswith('y'):
                    logger.info("❌ Cancelled - database storage aborted")
                    return False
                logger.info(f"✅ Confirmed deletion of {existing_count} records")
            else:
                logger.info(f"🗄️  No existing records found for regulation: {regulation_name}")
                
        except Exception as table_error:
            # Table probably doesn't exist
            if "does not exist" in str(table_error):
                logger.info("🗄️  Comments table does not exist")
                response = input("Create the comments table? (y/N): ")
                if not response.lower().startswith('y'):
                    logger.info("❌ Cancelled - table creation aborted")
                    return False
                
                # Read and execute schema
                try:
                    # Rollback any existing transaction
                    conn.rollback()
                    
                    with open('schema.sql', 'r') as f:
                        schema_sql = f.read()
                    cursor.execute(schema_sql)
                    conn.commit()
                    logger.info("✅ Comments table created successfully")
                except Exception as e:
                    logger.error(f"Failed to create table: {e}")
                    conn.rollback()
                    return False
            else:
                # Some other database error
                raise table_error
        
        return True
        
    except Exception as e:
        logger.error(f"Database check failed: {e}")
        return False
    finally:
        conn.close()

def store_in_postgres_from_parquet(parquet_file: str, regulation_name: str, docket_id: str):
    """Store analyzed comments in PostgreSQL database from Parquet file."""
    conn = get_db_connection()
    if not conn:
        logger.warning("⚠️  Database connection failed, skipping PostgreSQL storage")
        return
    
    # Load data from Parquet
    logger.info(f"Loading data from {parquet_file}")
    df = pd.read_parquet(parquet_file)
    analyzed_comments = df.to_dict('records')
    
    try:
        cursor = conn.cursor()
        
        # Clear existing data for this regulation (already confirmed in main)
        logger.info(f"Clearing existing data for regulation: {regulation_name}")
        cursor.execute("DELETE FROM comments WHERE regulation_name = %s", (regulation_name,))
        deleted_count = cursor.rowcount
        if deleted_count > 0:
            logger.info(f"✅ Deleted {deleted_count} existing records")
        else:
            logger.info("No existing records found to delete")
        
        # Prepare batch insert data
        batch_data = []
        for comment in analyzed_comments:
            analysis = comment.get('analysis', {})
            
            # Parse date if it exists
            submission_date = None
            if comment.get('date'):
                try:
                    from datetime import datetime
                    submission_date = datetime.fromisoformat(comment['date'].replace('Z', '+00:00'))
                except:
                    submission_date = None
            
            batch_data.append((
                comment['id'],
                comment.get('submitter', ''),
                comment.get('organization', ''),
                submission_date,
                comment.get('comment_text', ''),
                comment.get('attachment_text', ''),
                comment.get('text', ''),
                analysis.get('stance'),
                analysis.get('key_quote'),
                analysis.get('rationale'),
                bool(comment.get('attachment_text', '').strip()),
                'gemini-2.0-flash',  # TODO: get from args
                regulation_name,
                docket_id
            ))
        
        # Process in batches of 1000 records at a time
        batch_size = 1000
        total_batches = (len(batch_data) + batch_size - 1) // batch_size
        
        for i in range(0, len(batch_data), batch_size):
            batch_chunk = batch_data[i:i + batch_size]
            batch_num = (i // batch_size) + 1
            logger.info(f"Inserting batch {batch_num}/{total_batches} ({len(batch_chunk)} records)")
            
            cursor.executemany("""
                INSERT INTO comments (
                    comment_id, submitter_name, organization, submission_date,
                    comment_text, attachment_text, combined_text,
                    stance, key_quote, rationale,
                    has_attachments, model_used, regulation_name, docket_id
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """, batch_chunk)
        
        conn.commit()
        logger.info(f"✅ Stored {len(batch_data)} comments in PostgreSQL database (batch insert)")
        
    except Exception as e:
        logger.error(f"Database storage failed: {e}")
        conn.rollback()
    finally:
        conn.close()

def main():
    parser = argparse.ArgumentParser(description='Generic regulation comment analysis pipeline')
    parser.add_argument('--regulation', type=str, help='Regulation slug under regulations/<slug>/. The pipeline chdirs into it so config, source CSV, attachments, and outputs all resolve there.')
    parser.add_argument('--csv', type=str, default=None, help='Path to comments CSV file (default: source.csv in the regulation dir)')
    parser.add_argument('--output', type=str, default=None, help='Output Parquet file (default: full_run.parquet in the regulation dir)')
    parser.add_argument('--sample', type=int, help='Process only N random comments for testing')
    parser.add_argument('--model', type=str, default='gpt-5.4-nano', help='LLM model to use (LiteLLM model string, e.g. gpt-4o-mini)')
    parser.add_argument('--truncate', type=int, default=50000, help='Truncate comment text to N characters before LLM analysis (default: 50000)')
    parser.add_argument('--to-database', action='store_true', help='Store results in PostgreSQL database (requires DATABASE_URL in .env)')
    parser.add_argument('--workers', type=int, default=8, help='Number of parallel workers for LLM calls (default: 8)')
    parser.add_argument('--batch-size', type=int, default=50, help='Batch size for parallel processing (default: 50)')
    parser.add_argument('--no-parallel', action='store_true', help='Disable parallel processing (use sequential)')
    parser.add_argument('--use-gemini', action='store_true', help='Use a vision LLM (OpenAI) for attachment image OCR (requires OPENAI_API_KEY)')
    parser.add_argument('--no-verify', action='store_true', help='Skip the second-pass stance/entity verification step')
    parser.add_argument('--reprocess', action='store_true', help='Reprocess all comments even if output file exists (default: incremental)')
    parser.add_argument('--force', action='store_true', help='Bypass the safety guard that refuses to overwrite a large parquet with far fewer rows')

    args = parser.parse_args()

    # Resolve the regulation working directory. All config/data/output paths are
    # relative to it, so we chdir in and let the bare-relative reads/writes land there.
    if args.regulation:
        reg_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'regulations', args.regulation)
        if not os.path.isdir(reg_dir):
            raise SystemExit(f"Regulation directory not found: {reg_dir}")
        os.chdir(reg_dir)
        logger.info(f"Working in regulation directory: {reg_dir}")
    if args.csv is None:
        args.csv = 'source.csv'
    # Every run asks regulations.gov how many comments were submitted (published
    # ones are all we analyze). A failure only keeps the previous value.
    comments_received.refresh(Path('.'), csv_path=args.csv)
    # Sample runs are throwaway smoke tests — never let them write over the
    # canonical full-corpus outputs (full_run.parquet / index.html /
    # comment_detail.json). Namespace their output and skip the report.
    if args.sample and args.output is None:
        args.output = f'sample_{args.sample}.parquet'
        logger.info(f"--sample set: writing to {args.output} (canonical files untouched)")
    if args.output is None:
        args.output = 'full_run.parquet'

    try:
        # Load regulation info from config
        regulation_name, docket_id = load_regulation_info()
        
        # Check database status early if database storage is requested
        if args.to_database:
            logger.info("=== DATABASE CHECK ===")
            if not check_database_status(regulation_name):
                logger.info("Exiting due to database check cancellation")
                return
        
        # Step 1: Read comments from CSV with attachments (sampling applied inside)
        logger.info("=== STEP 1: Loading Comments ===")
        comments = read_comments_from_csv(args.csv, sample_size=args.sample, use_gemini=args.use_gemini)
        
        # Step 2: Create deduplication table
        logger.info("=== STEP 2: Creating Deduplication Table ===")
        unique_comments, duplicate_mapping = create_dedup_table(comments)
        
        # Step 3: Analyze only unique comments (incremental if output exists)
        logger.info("=== STEP 3: Analyzing Unique Comments ===")

        # Load previous results for incremental mode
        previous_results = {}
        # Kept for the quality gate below: which comments the corpus already had,
        # and what it looked like, so this run can be compared against it.
        previous_ids = set()
        previous_analyses = []
        if not args.reprocess and os.path.exists(args.output):
            try:
                prev_df = pd.read_parquet(args.output)
                previous_ids = set(prev_df['id'])
                previous_analyses = list(prev_df['analysis'])
                # Build the text-keyed reuse cache, but guard against an
                # INCONSISTENT cache: if the same text maps to two different
                # stances (e.g. a misaligned rebuild, or duplicate-ID fallout),
                # reusing it by text-key would propagate the wrong analysis to
                # every copy of that text. Detect such text-keys and DROP them so
                # they get freshly re-analyzed instead of silently poisoning.
                cache_bucket = {}
                ambiguous_keys = set()
                unanalyzed = 0
                for _, row in prev_df.iterrows():
                    analysis = row.get('analysis')
                    if not isinstance(analysis, dict) or not analysis:
                        # A failed analysis is not a result. Caching it would mark the
                        # comment "already analyzed" forever, so one transient API error
                        # (rate limit, exhausted credits) would become a permanent hole
                        # that quietly drags every published percentage down. Leave the
                        # key out so the comment is retried on the next run.
                        unanalyzed += 1
                        continue
                    text_key = (row.get('text', '') or '').strip().lower()
                    bucket = _stance_bucket(row.get('analysis'))
                    if text_key in cache_bucket and cache_bucket[text_key] != bucket:
                        ambiguous_keys.add(text_key)
                    else:
                        cache_bucket[text_key] = bucket
                        previous_results[text_key] = row.to_dict()
                for k in ambiguous_keys:
                    previous_results.pop(k, None)
                if ambiguous_keys:
                    logger.warning(f"Reuse cache: {len(ambiguous_keys)} text-key(s) map to "
                                   f"CONFLICTING stances — dropping them so they are re-analyzed "
                                   f"rather than reused. This indicates a misaligned/corrupted cache.")
                if unanalyzed:
                    logger.info(f"Reuse cache: {unanalyzed:,} previous row(s) had no analysis "
                                f"(earlier failures) — they will be re-analyzed, not reused")
                logger.info(f"Loaded {len(previous_results)} previously analyzed results from {args.output}")
            except Exception as e:
                logger.warning(f"Could not load previous results: {e}")

        if previous_results:
            # Split unique comments into already-analyzed and new
            new_comments = []
            reused_comments = []
            for comment in unique_comments:
                text_key = comment['text'].strip().lower()
                if text_key in previous_results:
                    prev = previous_results[text_key]
                    comment['analysis'] = prev.get('analysis')
                    reused_comments.append(comment)
                else:
                    new_comments.append(comment)

            logger.info(f"Reusing {len(reused_comments)} previously analyzed comments")
            logger.info(f"Analyzing {len(new_comments)} new comments")

            if new_comments:
                if args.no_parallel:
                    new_analyzed = analyze_comments(new_comments, args.model, args.truncate, parallel=False)
                else:
                    new_analyzed = analyze_comments_parallel(new_comments, args.model, args.truncate, args.workers, args.batch_size, output_file=args.output)
            else:
                new_analyzed = []

            unique_analyzed_comments = reused_comments + new_analyzed
        else:
            if args.no_parallel:
                unique_analyzed_comments = analyze_comments(unique_comments, args.model, args.truncate, parallel=False)
            else:
                unique_analyzed_comments = analyze_comments_parallel(unique_comments, args.model, args.truncate, args.workers, args.batch_size, output_file=args.output)

        # Step 4: Merge analysis results back to full dataset
        logger.info("=== STEP 4: Merging Results ===")
        analyzed_comments = merge_analysis_results(unique_analyzed_comments, duplicate_mapping, load_yaml_config())

        # Save after merge so LLM work is never lost
        logger.info("=== Saving intermediate results ===")
        save_results(analyzed_comments, args.output, force=args.force)
        # Clean up checkpoint now that results are saved
        if os.path.exists(CHECKPOINT_FILE):
            os.remove(CHECKPOINT_FILE)
            logger.info("Cleaned up analysis checkpoint")

        # Step 5: Verify ambiguous stance classifications with stronger model
        if args.no_verify:
            logger.info("=== STEP 5: Stance Verification (skipped: --no-verify) ===")
        else:
            logger.info("=== STEP 5: Stance Verification ===")
            from verify_stances import verify_stances
            analyzed_comments = verify_stances(analyzed_comments)

        # Step 6: Detect form letter campaigns
        logger.info("=== STEP 6: Campaign Detection ===")
        campaign_cfg = (load_yaml_config() or {}).get('campaigns') or {}
        analyzed_comments = detect_campaigns(
            analyzed_comments, min_chars=campaign_cfg.get('min_chars', 100),
            resolve_overlaps=campaign_cfg.get('resolve_overlaps', False),
            lsa_k=campaign_cfg.get('lsa_k', 200))

        # Step 6a: Sweep personalized comments the primary pass missed into a
        # campaign it already found (config: campaigns.sweep_orphans, default on).
        if campaign_cfg.get('sweep_orphans', True):
            analyzed_comments = sweep_orphans_into_campaigns(
                analyzed_comments,
                threshold=campaign_cfg.get('sweep_threshold', 0.75),
                min_chars=campaign_cfg.get('min_chars', 100),
                min_canon_shingles=campaign_cfg.get('sweep_min_canon_shingles', 30))

        # Step 6b: Cluster campaigns into letter families
        analyzed_comments = cluster_families(analyzed_comments)

        # Step 6c (opt-in, config: campaigns.letters): merge campaigns that are
        # the same letter by latent-semantic similarity. Adds letter_id/letter_label.
        if campaign_cfg.get('letters', False):
            analyzed_comments = cluster_letters(
                analyzed_comments, threshold=campaign_cfg.get('letters_threshold', 0.9),
                lsa_k=campaign_cfg.get('lsa_k', 200))

        # Step 7: Save final results
        logger.info("=== STEP 7: Saving Final Results ===")
        save_results(analyzed_comments, args.output, force=args.force)

        # Read what is currently live BEFORE the changelog is rewritten below,
        # so the gate compares against the published figures rather than its own.
        published = published_baseline()

        # State is saved above, so nothing this run did is lost — but a run that
        # could not reach the API must not go on to publish. An exhausted key
        # fails every analysis AND every attachment OCR, and both failures are
        # survivable per-comment: the comment lands with no stance, or with its
        # attached letter missing. The run then exits green and quietly publishes
        # a smaller, wronger dataset (Aug 2026: 161 comments unanalysed and ~174
        # attachments dropped took the oppose share from 94.0% to 92.2%). Stop
        # here instead, and let the next run pick the work back up.
        blocked = [c for c in analyzed_comments
                   if _is_credentials_error(c.get('analysis_error'))]
        if blocked:
            logger.error(
                f"{len(blocked):,} comment(s) could not be analysed because the API "
                f"rejected the request (no credits / rate limit). State was saved, so "
                f"re-running once the account is funded will pick them up. Refusing to "
                f"generate or publish a report from data this run could not complete.")
            logger.error(f"  first error: {blocked[0].get('analysis_error')}")
            sys.exit(1)

        # Same idea, one level up: the run completed, but does what it produced
        # actually resemble the corpus it is joining? State is already saved, so
        # stopping here costs nothing but the publish.
        problems = check_batch_quality(analyzed_comments, previous_ids,
                                       previous_analyses, load_yaml_config(),
                                       published_shares=published)
        if problems:
            if args.force:
                logger.warning("Quality gate flagged this run, continuing anyway (--force):")
                for p in problems:
                    logger.warning(f"  - {p}")
            else:
                logger.error(
                    "Quality gate: this run does not look like the corpus it is joining. "
                    "State was saved; nothing is lost. Check the figures below, then re-run "
                    "with --force if the change is real (e.g. an organised campaign landing).")
                for p in problems:
                    logger.error(f"  - {p}")
                sys.exit(1)

        # Only now record the update. Doing this after the guards means a run that
        # was stopped never leaves behind a changelog entry claiming it published,
        # and never moves the baseline the next run will be measured against.
        record_data_changelog(len(analyzed_comments),
                              shares=stance_shares([c.get('analysis') for c in analyzed_comments]))

        # Step 7: Store in PostgreSQL
        if args.to_database:
            logger.info("=== STEP 7: Database Storage ===")
            store_in_postgres_from_parquet(args.output, regulation_name, docket_id)
        else:
            logger.info("=== STEP 7: Skipping Database Storage ===")
            logger.info("Use --to-database flag to store in PostgreSQL")

        # Generate HTML report (skipped for sample runs so the canonical
        # index.html / comment_detail.json the live site uses stay untouched).
        logger.info("=== STEP 8: Generating HTML Report ===")
        if args.sample:
            logger.info("--sample set: skipping HTML report (canonical report untouched)")
        else:
            try:
                from generate_report import load_results_parquet, generate_html

                html_output = "index.html"
                logger.info(f"Loading results from {args.output}...")
                comments = load_results_parquet(args.output)

                logger.info(f"Generating HTML report: {html_output}")
                generate_html(comments, {}, {}, html_output, parquet_source=args.output)

                logger.info(f"✅ HTML report generated: {html_output}")

            except Exception as e:
                logger.error(f"HTML report generation failed: {e}")
                logger.info("Pipeline completed but without HTML report")
        
        # Summary
        logger.info("=== PIPELINE COMPLETE ===")
        logger.info(f"Processed {len(analyzed_comments)} comments")
        logger.info(f"Results saved to: {args.output} (Parquet format)")
        logger.info(f"HTML report: index.html")
        
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")
        raise

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        # Ctrl-C anywhere in the pipeline lands here instead of a raw traceback.
        # Whatever analysis had completed is already checkpointed (see the
        # KeyboardInterrupt handler in analyze_comments_parallel), so re-running
        # picks up where this left off rather than redoing the work.
        logger.warning("Interrupted by user (Ctrl-C). Any completed analysis was checkpointed; rerun to resume.")
        raise SystemExit(130)
    except LLMCredentialsError as e:
        # Exit non-zero so a scheduled run goes red and someone is told. Unlike a
        # regulations.gov rate limit — which resolves itself within the hour and
        # exits 0 — a rejected key needs a human to refill or replace it. Comments
        # already fetched stay in source.csv and everything already analyzed stays
        # checkpointed, so the next run resumes without redoing any of it.
        logger.error("Stopping: the LLM API key was rejected (invalid or out of credit).")
        logger.error("  %s", e)
        logger.error("Fetched comments and completed analyses are saved; rerun once the key works.")
        raise SystemExit(1)
