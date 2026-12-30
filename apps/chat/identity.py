"""Separate an incoming Chilean RUT from any text before storing the message."""
import re
import unicodedata

RECEIVED = '[RUT recibido]'
INVALID = '[Revisar RUT]'
_ID = re.compile(
    r'(?<![\d.])(?:'
    r'(?:[0-9]{1,2}(?:[. ][0-9]{3}){2}|[0-9]{6,8}) *-? *'
    r'|(?:[0-9]{1,3}[. ][0-9]{3}|[0-9]{1,5}) *- *'
    r')[0-9kK](?!\w)'
)
_LABEL = re.compile(r'\br\.?u\.?t\b',re.I)
_PRIVATE = re.compile(r'(?:\d[ .\-]*){6,}[0-9kK]')
_PREFIX = re.compile(r'^(?:hola[, ]*)?(?:(?:el |mi )?r\.?u\.?t\.?(?: de (?:mi |la )?(?:empresa|negocio))?(?: es)?)?\s*[:.,-]?\s*$',re.I)


def _clean(text):
    return re.sub(r'[^\S\n]', ' ', re.sub('[‐‑‒–—−]', '-',unicodedata.normalize("NFKC",text)))


def canonical(value):
    token = re.sub(r'[. -]', '', _clean(value)).upper()
    if not re.fullmatch(r'[1-9][0-9]{0,7}[0-9K]', token):
        return None
    number = token[:-1]
    check = sum(int(d)*(2+i%6) for i,d in enumerate(reversed(number)))
    if '0K987654321'[check%11] != token[-1]:
        return None
    return number+'-'+token[-1]


def protect(text):
    """The second return value is only for short-lived verification in memory."""
    clean = _clean(text)
    matches = list(_ID.finditer(clean))
    if len(matches) == 1:
        match = matches[0]
        rut = canonical(match[0])
        other = clean[:match.start()]+' '+clean[match.end():]
        if rut and not _PRIVATE.search(other):
            return RECEIVED, rut
    if matches or _PRIVATE.search(clean) or (_LABEL.search(clean) and re.search(r'\d',clean)):
        return INVALID, None
    return text, None


def accompanying_order(text):
    clean = _clean(text)
    match = _ID.search(clean)
    if match and _PREFIX.fullmatch(clean[:match.start()].strip()):
        return re.sub(r'^y\s+', '', clean[match.end():].strip(' .,;:\n'),flags=re.I)
    return ''


def safe_for_model(text):
    return (RECEIVED not in text and INVALID not in text and not _LABEL.search(text)
            and protect(text)[0]==text)
