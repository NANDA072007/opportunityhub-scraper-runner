"""Shared eligibility filters for Indian students and early-career talent.

Used across ATS, startup, and remote connectors so noisy US/EU-locked roles,
ambiguous non-India remote postings, senior/leadership roles, and 5+ year
experience jobs are filtered out consistently before normalization/storage.
"""

from __future__ import annotations

import re
from typing import Iterable, Optional, Sequence

from backend.pipeline.data_contract import derive_geo_eligibility

_ELIGIBLE_GEO_CODES = frozenset({"IN", "GLOBAL"})

# Explicit early-career / student keywords in title that override generic words
# like "lead" in "Lead Generation Intern" or "management" in "Management Trainee".
_STUDENT_OVERRIDE_RE = re.compile(
    r"\b(?:intern|internship|interns|trainee|apprentice|apprenticeship|"
    r"fellowship|campus|student|fresher|freshers|new\s+grad|graduate\s+program|"
    r"co-?op|summer\s+analyst|winter\s+analyst)\b",
    re.IGNORECASE,
)

# Junior/entry prefixes that make an otherwise mid-level "Manager" title
# early-career (e.g. Associate Product Manager, Assistant Manager, Junior PM).
_JUNIOR_MANAGER_OVERRIDE_RE = re.compile(
    r"\b(?:associate|junior|jr\.?|assistant|asst\.?|entry[-\s]?level)\b",
    re.IGNORECASE,
)
_HARD_LEADERSHIP_RE = re.compile(
    r"\b(?:senior|sr\.?|staff|principal|distinguished|director|vp|"
    r"vice\s+president|head\s+of|chief|cto|cfo|coo|ceo|cmo|cio|ciso|svp|evp|avp|"
    r"partner|president)\b",
    re.IGNORECASE,
)

# Senior / leadership / high-band role indicators in job titles.
_SENIOR_TITLE_RE = re.compile(
    r"(?:"
    r"\b(?:senior|sr\.?|staff|principal|distinguished|director|vp|"
    r"vice\s+president|head\s+of|chief|cto|cfo|coo|ceo|cmo|cio|ciso|"
    r"architect|manager|mgr|president|partner|avp|svp|evp|"
    r"engineering\s+manager|product\s+leader|general\s+manager)\b"
    r"|\b(?:tech|team|engineering|qa|design|product|data|analytics|devops|"
    r"platform|security|cloud|mobile|frontend|backend|fullstack|full-stack)\s+lead\b"
    r"|\blead\s+(?:software|engineer|developer|architect|analyst|designer|"
    r"scientist|manager|consultant|recruiter|pm|sdet|devops|sre)\b"
    r"|\b(?:sde|swe|mts|eng)\s*[-–—]?\s*(?:iii|iv|v|3|4|5)\b"
    r"|\b(?:level|band)\s*(?:5|6|7|8|9|10)\b"
    r"|\b(?:l5|l6|l7|l8|e5|e6|e7|ic4|ic5|ic6)\b"
    r"|\biii\b|\biv\b"
    r")",
    re.IGNORECASE,
)

_SENIOR_EXPERIENCE_LEVELS = frozenset(
    {
        "senior",
        "sr",
        "lead",
        "staff",
        "principal",
        "manager",
        "director",
        "executive",
        "vp",
        "head",
    }
)

# Patterns that specifically express required years of work experience.
_REQ_YEARS_PATTERNS = (
    re.compile(
        r"\b(?:minimum|min\.?|at\s+least|requires?|with)\s+(\d{1,2})\s*\+?\s*"
        r"(?:to\s+\d{1,2}\s+|-\s*\d{1,2}\s+)?(?:years?|yrs?)\s+(?:of\s+)?(?:experience|exp\b|work)",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(\d{1,2})\s*(?:\+|plus)\s*(?:years?|yrs?)\s+(?:of\s+)?"
        r"(?:relevant\s+|industry\s+|professional\s+|hands-on\s+|software\s+|work\s+)?(?:experience|exp\b)",
        re.IGNORECASE,
    ),
    re.compile(
        r"\b(\d{1,2})\s*[-–]\s*\d{1,2}\s*(?:years?|yrs?)\s+(?:of\s+)?"
        r"(?:relevant\s+|industry\s+|professional\s+|hands-on\s+|work\s+)?(?:experience|exp\b)",
        re.IGNORECASE,
    ),
)

_EXPLICIT_FOREIGN_LOCK_RE = re.compile(
    r"\b(?:"
    r"u\.?s\.?\s*only|united\s+states\s*only|usa\s*only|us-only|us\s+based|"
    r"north\s+america\s*only|americas\s*only|canada\s*only|"
    r"eu\s*only|europe\s*only|uk\s*only|united\s+kingdom\s*only|"
    r"emea\s*only|latam\s*only|"
    r"must\s+be\s+(?:authorized|eligible)\s+to\s+work\s+in\s+the\s+(?:united\s+states|u\.?s\.?|uk|eu|canada)|"
    r"us\s+work\s+authorization\s+required"
    r")\b",
    re.IGNORECASE,
)

_EXPLICIT_GLOBAL_REMOTE_RE = re.compile(
    r"\b(?:"
    r"worldwide|anywhere\s+in\s+the\s+world|work\s+from\s+anywhere|"
    r"remote\s*[-–(:/]\s*(?:global|worldwide|anywhere)|"
    r"(?:global|worldwide)\s+remote|fully\s+distributed"
    r")\b",
    re.IGNORECASE,
)

_MAX_EARLY_CAREER_MIN_YEARS = 4


def is_india_or_global_eligible(
    location: Optional[str],
    geo_eligibility: Optional[Iterable[str]] = None,
    source_slug: Optional[str] = None,
    description: Optional[str] = None,
) -> bool:
    """Return True iff the role is eligible in India or explicitly global/worldwide.

    Foreign-locked roles (US/EU/UK/CA/etc.) and ambiguous bare ``Remote`` roles
    from non-Indian sources return False so Indian students never see noise.
    """
    combined_loc = (location or "").strip()
    desc_text = (description or "").strip()

    if combined_loc and _EXPLICIT_FOREIGN_LOCK_RE.search(combined_loc):
        # Allow only if India is also explicitly listed alongside a region string.
        if "india" not in combined_loc.lower():
            return False

    codes: Sequence[str]
    if geo_eligibility is not None:
        codes = [str(c).strip().upper() for c in geo_eligibility if str(c).strip()]
    else:
        codes = derive_geo_eligibility(combined_loc or None, source_slug)

    code_set = set(codes)
    if code_set & _ELIGIBLE_GEO_CODES:
        # Double-check description doesn't hard-lock to US work authorization when
        # the location field only said "Global"/"Remote".
        if "IN" not in code_set and desc_text and _EXPLICIT_FOREIGN_LOCK_RE.search(desc_text):
            if "india" not in desc_text.lower():
                return False
        return True

    # If explicit foreign country codes were derived without IN/GLOBAL, reject.
    if code_set:
        return False

    # Empty derived codes (e.g. bare "Remote", empty location): check for explicit
    # global/worldwide cues in location text before rejecting ambiguous remote.
    if combined_loc and _EXPLICIT_GLOBAL_REMOTE_RE.search(combined_loc):
        return True

    return False


def _extract_required_min_years(text: str) -> Optional[int]:
    if not text:
        return None
    matches: list[int] = []
    for pattern in _REQ_YEARS_PATTERNS:
        for m in pattern.finditer(text):
            try:
                years = int(m.group(1))
            except (TypeError, ValueError):
                continue
            if 0 <= years <= 30:
                matches.append(years)
    return min(matches) if matches else None


def is_early_career_eligible(
    title: str,
    description: str = "",
    experience_level: Optional[str] = None,
    min_years: Optional[int] = None,
) -> bool:
    """Return True iff the opportunity fits students, freshers, or 0–4 yr roles."""
    clean_title = (title or "").strip()
    if not clean_title:
        return False

    is_student_role = bool(_STUDENT_OVERRIDE_RE.search(clean_title))

    if _SENIOR_TITLE_RE.search(clean_title) and not is_student_role:
        # Allow "Associate Product Manager" / "Assistant Manager" / "Junior Manager"
        # unless a hard leadership keyword (Director/VP/Senior/Staff/Head) is also present.
        if (
            _JUNIOR_MANAGER_OVERRIDE_RE.search(clean_title)
            and not _HARD_LEADERSHIP_RE.search(clean_title)
        ):
            pass
        else:
            return False

    if experience_level:
        exp_norm = experience_level.strip().lower()
        if exp_norm in _SENIOR_EXPERIENCE_LEVELS and not is_student_role:
            return False

    if min_years is not None and min_years > _MAX_EARLY_CAREER_MIN_YEARS and not is_student_role:
        return False

    if not is_student_role:
        inferred_years = _extract_required_min_years(f"{clean_title}\n{description[:4000]}")
        if inferred_years is not None and inferred_years > _MAX_EARLY_CAREER_MIN_YEARS:
            return False

    return True
