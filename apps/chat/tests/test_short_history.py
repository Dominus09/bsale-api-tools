"""Short invoice previews and lossless WhatsApp navigation with synthetic data."""
import re
from unittest import TestCase

import purchase_history as history


def receipt(start, count, date='2026-12-29', label='Producto'):
    return dict(date=date, items=[dict(name=f'{label} {i:03}',quantity=str(i+1))
                                  for i in range(start, start+count)])


class ShortHistory(TestCase):
    def follow(self, invoices, page):
        while True:
            body = history.render(invoices, page)
            self.assertLessEqual(len(body.encode('utf-16-le')) // 2, 1000)
            self.assertLessEqual(body.count('• '),8)
            yield body
            next_page = re.search(r'!prueba (historial \d+)', body)
            if not next_page:
                break
            self.assertEqual(history.page_for(next_page[1]), max(1,page)+1)
            page = max(1,page)+1
            self.assertLessEqual(page,sum(len(bill['items']) for bill in invoices))

    def test_preview_only_first_invoice_even_when_two_share_date(self):
        bills = [receipt(0,27),receipt(27,16),receipt(43,23,'2026-12-22')]
        preview = history.render(bills,history.page_for('Qué compré la última vez?'))
        self.assertIn('última factura',preview)
        self.assertIn('más de una factura',preview)
        self.assertIn('Quedan 22 líneas',preview)
        self.assertEqual(re.findall(r'Producto (\d+)',preview),[f'{i:03}' for i in range(5)])
        self.assertIn('!prueba historial 2',preview)
        self.assertNotIn('22/12',preview)
        for start in (0,1):
            pages = list(self.follow(bills,start))
            self.assertIn('continuación',pages[1])
            self.assertIn('Factura 2 · 29/12/2026',' '.join(pages))
            self.assertIn('Factura 3 · 22/12/2026',' '.join(pages))
            self.assertEqual(re.findall(r'Producto (\d+) · (\d+) unidad',' '.join(pages)),
                             [(f'{i:03}',str(i+1)) for i in range(66)])
            self.assertIn(f'Página {len(pages)} de {len(pages)}', pages[-1])
            self.assertNotIn('!prueba historial',pages[-1])

    def test_preview_boundary_never_skips_the_last_lines(self):
        for n in (1,5,6,7,8,9,13):
            bills = [receipt(0,n)]
            preview = history.render(bills,0)
            self.assertEqual(preview.count('• '), n if n<=6 else 5)
            if n > 6:
                self.assertIn(f'Quedan {n-5} líneas',preview)
                self.assertIn('!prueba historial',preview)
            if 6 < n <= 8:
                self.assertNotIn('historial 2',preview)
                self.assertEqual(history.render(bills,1).count('• '),n)
            if n <= 6:
                self.assertNotIn('Quedan',preview)
            self.assertIn('no está disponible',history.render(bills,99))

    def test_wide_text_and_duplicate_lines_are_kept_in_full(self):
        line = dict(name='Jugo ' + '🧃'*245,quantity='2222.123400')
        bills = [dict(date='2026-10-30',items=[line]*7)]
        pages = list(self.follow(bills,0))
        self.assertEqual(' '.join(pages).count('🧃'*245+' · 2.222,1234 unidades'),7)
        self.assertIn('Quedan 6 líneas',pages[0])
