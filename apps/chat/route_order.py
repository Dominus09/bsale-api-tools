"""Local vocabulary for the Melinka route. Never infer quantities from formats."""
import re

import order_text


def normalize(text):
    # Leave general conversation, punctuation and numbers alone. "Sin" only
    # designates a specific variant for these two product characteristics.
    text = re.sub(r'\b(?:la|el) que no (?:tiene|trae|lleva) gas\b','singas',text,flags=re.I)
    text = re.sub(r'\b(?:la|el) que (?:tiene|trae|lleva) gas\b','congas',text,flags=re.I)
    text = re.sub(r'\b(?:la|el) que viene (con|sin) gas\b',r'\1 gas',text,flags=re.I)
    text = re.sub(r'\b(?:sin\s+|s\s*/\s*)gas\b','singas',text,flags=re.I)
    text = re.sub(r'\b(?:con\s+|c\s*/\s*)gas\b','congas',text,flags=re.I)
    text = re.sub(r'\bsin\s+az[uú]car\b','zero',text,flags=re.I) if re.search(
        r'\b(?:coca(?:cola)?|fanta|sprite)\b',text,re.I) else text
    text = re.sub(r'\bcocacola\b','coca cola',text,flags=re.I)
    text = re.sub(r'\b(?:de )?(?:(?:un|1) )?litro y medio\b','1.5 litros',text,flags=re.I)
    return text


def bulk(text):
    """Accept explicit multiline orders beyond a single small WhatsApp list."""
    parts = [s.strip() for s in text.splitlines() if s.strip()]
    if len(parts)<=8:
        return None
    while parts and parts[0].casefold().strip(" .,:¡!") in (
            "hola","buenas","buenos días","buenos dias","buenas tardes","buenas noches","mi pedido",
            "pedido","cotización","cotizacion","necesito","me cotizas","me cotizas lo siguiente"):
        parts.pop(0)
    while parts and parts[-1].casefold().strip(" .,:¡!") in ("gracias","muchas gracias","por favor","porfa"):
        parts.pop()
    if len(parts)>90:
        return []
    orders = []
    for i,part in enumerate(parts,1):
        number = re.match(r'^(\d{1,2})[.)]\s+',part)
        if number:
            if int(number[1])!=i:
                return []
            part=part[number.end():]
        items = order_text.extract(part)
        if not items or len(items)!=1 or not items[0].query or not items[0].quantity or not items[0].unit:
            return []
        orders.append(items[0])
    return orders
