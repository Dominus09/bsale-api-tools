"""Short, whole-message replies to a quotation, interpreted without a model."""
import re
import unicodedata
from typing import Literal


Decision = Literal['confirm', 'decline', 'total', 'finish']

# Recognize a few conversational sequences rather than treating the first
# "sí" as approval. In particular, "si hay stock" introduces a condition.
_YES = r'(?:si+(?:p|po+h?)?|ya+p?|dale+|ok+(?:ey)?|okay|bueno|obvio|claro|de acuerdo|por supuesto|perfecto|vamos)'
_PLEASE = r'(?:por favor|porfa(?:vor|s)?|porfis|gracias|muchas gracias|pls)'
_SOFT = rf'(?:{_PLEASE}|po+h?|nomas)'
_CONFIRM = re.compile(
    rf'(?:(?:{_YES}(?: {_SOFT})? ){{0,2}}'
    rf'(?:{_YES}|calcula|calculalo|hazlo|mandamelo|si quiero|de una|(?:claro|obvio) que si))'
    rf'(?: {_SOFT}){{0,3}}'
)
_DECLINE = re.compile(
    rf'(?:no+(?:p|po+h?)?|todavia no|aun no|por ahora no|no por ahora|mejor no|'
    rf'no todavia|no aun|espera|seguir|seguir agregando|agregar otro|otro producto|'
    rf'quiero seguir agregando|prefiero seguir agregando)(?: {_SOFT}){{0,2}}'
)
_FINISH = re.compile(
    rf'(?:ya )?(?:list[oa]s?|estamos listos|estoy list[oa]|termine|eso es todo|seria todo|'
    rf'eso seria todo|seria eso|nada mas|no mas|no quiero nada mas|eso seria|'
    rf'finalizar|terminar|eso nomas|eso no mas|hasta ahi)(?: {_PLEASE}){{0,2}}'
)
_TOTAL = re.compile(
    rf'(?:{_YES} ){{0,2}}(?:{_PLEASE} )?'
    r'(?:(?:(?:dame|dime|pasame|mandame|calcula|calculame|saca|sacame|quiero|'
    r'quiero saber|ver|calcular|con|me das|me dices|me mandas|me calculas) )?'
    r'(?:el )?(?:total|subtotal)(?: final| de todo)?|'
    r'(?:y |quiero saber )?cuanto (?:me )?(?:es|seria|sale|saldria|queda|quedaria|llevo|da)'
    r'(?: el total| en total| todo)?|saca la cuenta|sacame la cuenta)'
    rf'(?: con (?:impuestos|iva))?(?: {_SOFT}){{0,2}}'
)


def classify(text: str) -> Decision | None:
    """'confirm' answers the pending question. Only 'total' asks for a total directly."""
    if not isinstance(text, str) or not text or len(text) > 160:
        return None
    key = unicodedata.normalize('NFC', text).casefold().translate(
        str.maketrans('áéíóúü', 'aeiouu'))
    # Leave numbers, unknown emoji, negatives and operators in place so the
    # full match rejects competing instructions, e.g. "sí + 2 cajas".
    key = re.sub(r'(?:👍|👌|✅)\ufe0f?[🏻-🏿]?', ' ok ', key)
    key = ' '.join(re.sub(r'[¡!.,…]+', ' ', key).split())
    if _TOTAL.fullmatch(key.strip('¿? ')):
        return 'total'
    if _DECLINE.fullmatch(key):
        return 'decline'
    if _FINISH.fullmatch(key):
        return 'finish'
    if _CONFIRM.fullmatch(key):
        return 'confirm'
    return None
