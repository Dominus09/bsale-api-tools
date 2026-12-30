"""Contract for the read-only invoice history with synthetic identifiers."""
from datetime import date
from decimal import Decimal
import os
import unittest
from unittest.mock import call, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from backend.routers import chat_melinka as channel

PATH = '/api/chat/melinka/history'
KEY = 'test-'+'x'*38
HEADERS = {'X-Quillotana-Chat-Key':KEY}
CONTACT = {'rut':'12345678-5','phone':'56900000001'}


def line(**changes):
    fields = dict(invoice=30,day=date(2026,12,28),complete=True,count=1,detail=403,
                  product='BEBIDA',variant=' LATA 350 CC (SEC 24) ',qty=Decimal('48.00'))
    return tuple((fields|changes).values())


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ,CHAT_ERP_TOKEN=KEY))
        self.connect = self.enterContext(patch.object(channel,'get_connection'))
        self.db = self.connect.return_value
        self.cur = self.db.cursor.return_value.__enter__.return_value
        app = FastAPI()
        app.include_router(channel.router,prefix='/api')
        self.http = self.enterContext(TestClient(app))

    def post(self,body=CONTACT):
        return self.http.post(PATH,json=body,headers=HEADERS)

    def test_auth_before_parsing_and_fixed_filters(self):
        for headers in ({},{'X-Quillotana-Chat-Key':'bad'},list(HEADERS.items())*2):
            self.assertEqual(self.http.post(PATH,headers=headers,content=b'{').status_code,403)
        self.assertEqual(self.http.get(PATH,headers=HEADERS).status_code,405)
        self.assertNotIn(PATH,self.http.get('/openapi.json').json()['paths'])
        self.assertEqual(self.http.post(PATH+'?limit=5',headers=HEADERS,json=CONTACT).status_code,400)
        for body in [CONTACT|{'rut':'12345678-6'},CONTACT|{'phone':'900000001'},CONTACT|{'client_id':1},{}]:
            self.assertEqual(self.post(body).json(),{'verified':False,'purchases':[]})
        self.connect.assert_not_called()

    def test_current_whatsapp_reverified_for_each_read_no_cache_or_customer_ids(self):
        self.cur.fetchall.side_effect = [[line()],[]]
        result = self.post()
        self.assertEqual(result.json(),{'verified':True,'purchases':[{
            'date':'2026-12-28','items':[{'name':'BEBIDA LATA 350 CC (SEC 24)','quantity':'48'}]}]})
        self.assertEqual(self.post().json(),{'verified':False,'purchases':[]})
        self.assertIn('no-store',result.headers['cache-control'])
        self.assertEqual(self.cur.execute.call_args_list,[
            call("SET TRANSACTION READ ONLY"),call("SET LOCAL statement_timeout = '8s'"),
            call(channel.HISTORY_SQL,('12345678-5','900000001'))]*2)
        self.db.commit.assert_not_called()
        self.assertEqual(self.db.rollback.call_count,2)
        self.assertEqual(self.db.close.call_count,2)

    def test_same_day_invoices_remain_separate_and_lines_complete(self):
        self.cur.fetchall.return_value = [line(count=2),line(count=2,detail=405,variant='PACK X 12',qty=Decimal('2')),
                    line(invoice=28,detail=414,qty=Decimal('1.5000')),
                    line(invoice=15,day=date(2026,12,1),detail=205)]
        result = self.post().json()['purchases']
        self.assertEqual([x['date'] for x in result],['2026-12-28','2026-12-28','2026-12-01'])
        self.assertEqual([len(x['items']) for x in result],[2,1,1])
        self.assertEqual(result[1]['items'][0]['quantity'],'1.5')
        self.assertEqual(result[0]['items'][1]['name'],'BEBIDA PACK X 12')

    def test_denial_and_verified_empty_are_distinct(self):
        self.cur.fetchall.side_effect=[[],[(None,)*8]]
        self.assertEqual(self.post().json(),{'verified':False,'purchases':[]})
        self.assertEqual(self.post().json(),{'verified':True,'purchases':[]})

    def test_bad_or_incomplete_rows_cannot_disclose_partial_history(self):
        for data in [[line(complete=False)], [line(count=2)], [line(count=2),line(count=2)],
                     [line(product=None)], [line(detail=None)], [line(qty=Decimal('NaN'))],
                     [line(qty=0)], [line(qty=Decimal('0.0000001'))], [line(qty=10**12)],
                     [line(invoice=n,detail=10+n) for n in range(1,5)]]:
            with self.subTest(data=data):
                self.cur.fetchall.return_value=data
                reply=self.post()
                self.assertEqual(reply.status_code,503)
                self.assertEqual(reply.json(),{'verified':False,'purchases':[]})
        self.cur.fetchall.side_effect=RuntimeError(str(CONTACT))
        result=self.post()
        self.assertEqual(result.status_code,503)
        self.assertNotIn(CONTACT['rut'],result.text)
