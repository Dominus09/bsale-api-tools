"""One unambiguous keyboard transposition grounded in the current ERP catalog."""

# Packaging words carry order semantics. Do not silently turn an unknown
# product into a different unit, container, assortment or sales condition.
_RESERVED = frozenset("""
    lata latas botella botellas pack packs sixpack multipack kilos gramos
    litro litros cajas unidades unidad sachet sacos retornable desechable
    combo combos gratis oferta ofertas promocion productos producto
""".split())


def transposed(words, items, tokenize):
    """Return corrected search words, or None. Never rank or select a SKU.

    Consider every catalog entry, even unavailable or differently sized
    products. A known term that failed with the requested size cannot be
    reinterpreted as another brand. No input or customer data is cached.
    """
    possible = {}
    for index, word in enumerate(words):
        if not word.isalpha() or not 5 <= len(word) <= 32 or word in _RESERVED:
            continue
        for i in range(len(word)-1):
            if word[i]==word[i+1]:
                continue
            candidate = word[:i] + word[i+1] + word[i] + word[i+2:]
            if candidate not in _RESERVED:
                possible.setdefault(candidate, []).append(index)
    if not possible:
        return None

    labels, categories = set(), set()
    for item in items:
        # Callers editing an existing quote may pass a single abbreviated
        # reference. It cannot establish uniqueness across the catalog.
        if 'sec' not in item:
            return None
        labels.update(tokenize(item['name']))
        categories.update(tokenize(item['type']))
    options = [(idx, term) for term in possible.keys() & labels for idx in possible[term]
               if words[idx] not in labels and words[idx] not in categories]
    if len(options)!=1:
        return None
    idx, term = options[0]
    return words[:idx]+[term]+words[idx+1:]
