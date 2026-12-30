"""Exercise the pilot with a real private database, no network or paid calls."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import luna
import service
from db import Database
from gowa import Gowa, GowaError
from service import AUTO, COPILOT, MANUAL, Chat, Conflict

PHONE = '56900000001'
OTHER = '56900000002'
REPLY = dict(body='La fecha se debe confirmar.', model=luna.MODEL, input_tokens=280,
             output_tokens=20, cost_usd_micro=38)


class ChatTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = Database(str(Path(temp.name) / 'chat.sqlite3'))
        self.addCleanup(self.db.close)
        self.clock = 1800000000
        self.enterContext(patch.object(service, 'now', lambda: self.clock))
        self.enterContext(patch.object(service, 'month', return_value='2026-12'))
        self.generate = self.enterContext(patch.object(luna, 'generate', return_value=REPLY))
        self.remote = []
        self.gateway = Mock(spec=Gowa)
        self.gateway.messages.side_effect = lambda phone, since: [
            row for row in self.remote if row['ts'] >= since
        ]
        self.gateway.send.side_effect = lambda phone, body, idempotency_key: 'sent-' + idempotency_key
        self.chat = Chat(self.db, self.gateway, 'test-key', {PHONE: 'Prueba'})

    def add(self, body='!prueba ¿Cuándo despachan?', outgoing=False):
        self.clock += 1
        self.remote.append(dict(id=f'm{len(self.remote)}', ts=self.clock, body=body, outgoing=outgoing))

    def incoming(self):
        self.add()
        self.chat.ingest(PHONE)
        return self.thread()['messages'][-1]['seq']

    def thread(self):
        return self.chat.snapshot()['contacts'][0]

    def test_manual_initiation_read_reply_and_repeated_request_are_free(self):
        self.chat.send(PHONE, 'Hola', 'hello')
        self.chat.send(PHONE, 'Hola', 'hello')
        self.incoming()
        self.assertEqual(self.thread()['unread'], 1)
        self.chat.edit(PHONE, read=True, note='Pendiente')
        self.assertEqual(self.thread()['unread'], 0)
        self.clock += 1
        self.chat.send(PHONE, 'Te confirmo luego.', 'reply')
        self.chat.ingest(PHONE)
        self.assertEqual([m['author'] for m in self.thread()['messages']], ['staff', 'contact', 'staff'])
        self.assertEqual(self.gateway.send.call_count, 2)
        usage = self.chat.snapshot()['usage']
        for k in ('calls', 'spent', 'inputs', 'outputs', 'held'):
            self.assertEqual(usage[k], 0)
        self.generate.assert_not_called()

    def test_unknown_phone_cannot_be_read_sent_or_automated(self):
        with self.assertRaises(Conflict):
            self.chat.ingest(OTHER)
        with self.assertRaises(Conflict):
            self.chat.send(OTHER, 'Hola', 'hello')
        with self.assertRaises(Conflict):
            self.chat.edit(OTHER, mode=AUTO)
        self.gateway.messages.assert_not_called()
        self.gateway.send.assert_not_called()
        self.generate.assert_not_called()

    def test_only_new_prefixed_inbound_text_once(self):
        self.chat.edit(PHONE, mode=AUTO)
        self.add('!prueba anterior')
        self.remote[-1]['ts'] = self.chat.started - 1
        self.add('!prueba mío', outgoing=True)
        for body in ('privado', '!pruebas hola', '!prueba', '!prueba   ', '!prueba a\0b',
                     '!prueba ' + 'a' * (luna.LATEST_BYTES + 1)):
            self.add(body)
        self.chat.ingest(PHONE)
        self.assertEqual(self.thread()['messages'], [])
        self.generate.assert_not_called()
        self.chat.edit(PHONE, mode=MANUAL)
        self.add('!prueba   texto  ')
        self.chat.ingest(PHONE)
        self.chat.ingest(PHONE)
        self.assertEqual([m['body'] for m in self.thread()['messages']], ['texto'])
        self.assertEqual(self.thread()['unread'], 1)
        self.gateway.send.assert_not_called()

    def test_copilot_draft_is_cached_across_restart(self):
        self.chat.edit(PHONE, mode=COPILOT)
        self.add('conversación privada')
        source = self.incoming()
        self.generate.assert_not_called()
        self.assertEqual(self.chat.suggest(PHONE, source), REPLY['body'])
        restarted = Chat(self.db, self.gateway, 'test-key', self.chat.contacts)
        self.assertEqual(restarted.suggest(PHONE, source), REPLY['body'])
        self.generate.assert_called_once()
        history = self.generate.call_args.args[2]
        self.assertEqual([m['body'] for m in history], ['¿Cuándo despachan?'])
        self.assertEqual(self.thread()['draft'], REPLY['body'])
        self.assertTrue(self.thread()['attempted'])
        usage = restarted.snapshot()['usage']
        self.assertEqual((usage['calls'], usage['inputs'], usage['outputs'], usage['spent'], usage['held']),
                         (1, 280, 20, 38, 0))
        self.gateway.send.assert_not_called()

    def test_no_key_or_zero_budget_disables_ai(self):
        self.chat.key = ''
        for mode in (AUTO, COPILOT):
            with self.assertRaises(Conflict):
                self.chat.edit(PHONE, mode=mode)
        self.chat.key = 'test-key'
        self.chat.edit(PHONE, mode=AUTO)
        self.chat.update_settings(luna.DEFAULT_PROMPT, 0)
        self.assertEqual(self.thread()['mode'], MANUAL)
        source = self.incoming()
        with self.assertRaises(Conflict):
            self.chat.suggest(PHONE, source)
        with self.assertRaises(Conflict):
            self.chat.edit(PHONE, mode=AUTO)
        self.generate.assert_not_called()

    def test_unknown_cost_remains_reserved_and_blocks_over_budget(self):
        self.chat.update_settings(luna.DEFAULT_PROMPT, 1)  # 10,000 micro-USD
        self.chat.edit(PHONE, mode=COPILOT)
        self.generate.side_effect = luna.LunaError('No se pudo confirmar la respuesta.')
        capacity = 10000 // luna.RESERVE_USD_MICRO
        for _ in range(capacity):
            source = self.incoming()
            for _attempt in range(2):
                with self.assertRaises(Conflict):
                    self.chat.suggest(PHONE, source)
            self.assertTrue(self.thread()['attempted'])
            self.assertFalse(self.thread()['draft'])
        extra = self.incoming()
        with self.assertRaises(Conflict):
            self.chat.suggest(PHONE, extra)
        usage = self.chat.snapshot()['usage']
        self.assertEqual(usage['held'], capacity * luna.RESERVE_USD_MICRO)
        self.assertEqual(usage['spent'], usage['held'])
        self.assertEqual(self.generate.call_count, capacity)
        self.assertEqual(usage['calls'], capacity)
        self.gateway.send.assert_not_called()

    def test_call_cap_applies_even_when_budget_remains(self):
        self.chat.edit(PHONE, mode=COPILOT)
        for _ in range(service.MAX_CALLS):
            self.chat.suggest(PHONE, self.incoming())
        extra = self.incoming()
        with self.assertRaises(Conflict):
            self.chat.suggest(PHONE, extra)
        self.assertEqual(self.generate.call_count, service.MAX_CALLS)
        self.assertLess(self.chat.snapshot()['usage']['spent'], self.chat.snapshot()['settings']['budget'])
        self.chat.send(PHONE, 'Respuesta manual', 'manual')
        self.gateway.send.assert_called_once()

    def test_unknown_send_is_not_retried(self):
        self.gateway.send.side_effect = GowaError('Sin confirmación.')
        for _ in range(2):
            with self.assertRaises(Conflict):
                self.chat.send(PHONE, 'Hola', 'manual')
        self.gateway.send.assert_called_once()
        self.assertEqual(self.thread()['messages'], [])
        self.generate.assert_not_called()

    def test_auto_sends_one_reply_for_latest_new_message_only(self):
        self.chat.edit(PHONE, mode=AUTO)
        self.add('!prueba Hola')
        self.add('!prueba ¿Cuándo despachan?')
        self.chat.ingest(PHONE)
        self.chat.ingest(PHONE)
        self.generate.assert_called_once()
        self.gateway.send.assert_called_once()
        self.assertEqual(self.gateway.send.call_args.args, (PHONE, '[Piloto IA] ' + REPLY['body']))
        self.assertEqual([m['author'] for m in self.thread()['messages']], ['contact', 'contact', 'ai'])
        self.assertEqual(self.chat.snapshot()['usage']['calls'], 1)
        self.chat = Chat(self.db, self.gateway, 'test-key', self.chat.contacts)
        self.assertEqual(self.thread()['mode'], MANUAL)

    def test_auto_ignores_pre_activation_stale_and_already_answered_messages(self):
        self.add()
        self.chat.edit(PHONE, mode=AUTO)
        self.chat.ingest(PHONE)
        self.add()
        self.clock += 91
        self.chat.ingest(PHONE)
        self.add()
        self.add('Ya le contesté', outgoing=True)
        self.chat.ingest(PHONE)
        self.generate.assert_not_called()
        self.gateway.send.assert_not_called()

    def test_auto_cancels_if_human_replies_from_phone_during_generation(self):
        def human_reply(*_):
            self.add('Ya le contesté', outgoing=True)
            return REPLY

        self.chat.edit(PHONE, mode=AUTO)
        self.generate.side_effect = human_reply
        self.add()
        with self.assertRaises(Conflict):
            self.chat.ingest(PHONE)
        self.chat.ingest(PHONE)
        self.generate.assert_called_once()
        self.gateway.send.assert_not_called()
        self.assertEqual(self.chat.snapshot()['usage']['spent'], REPLY['cost_usd_micro'])

    def test_auto_cancels_if_staff_replies_in_app_and_keeps_actual_charge(self):
        def staff_reply(*_):
            self.clock += 1
            self.chat.send(PHONE, 'Ya le contesté', 'staff')
            return REPLY

        self.chat.edit(PHONE, mode=AUTO)
        self.generate.side_effect = staff_reply
        self.add()
        with self.assertRaises(Conflict):
            self.chat.ingest(PHONE)
        self.chat.ingest(PHONE)
        self.generate.assert_called_once()
        self.gateway.send.assert_called_once_with(PHONE, 'Ya le contesté', idempotency_key='staff')
        usage = self.chat.snapshot()['usage']
        self.assertEqual((usage['calls'], usage['spent'], usage['held']), (1, REPLY['cost_usd_micro'], 0))

    def test_auto_cancels_when_operator_disables_it_during_generation(self):
        def disable(*_):
            self.chat.edit(PHONE, mode=MANUAL)
            return REPLY

        self.chat.edit(PHONE, mode=AUTO)
        self.generate.side_effect = disable
        self.add()
        with self.assertRaises(Conflict):
            self.chat.ingest(PHONE)
        self.gateway.send.assert_not_called()

    def test_delayed_generation_expires_without_sending(self):
        def delayed(*_):
            self.clock += 121
            return REPLY

        self.chat.edit(PHONE, mode=AUTO)
        self.generate.side_effect = delayed
        self.add()
        with self.assertRaises(Conflict):
            self.chat.ingest(PHONE)
        self.gateway.send.assert_not_called()

    def test_copilot_in_flight_request_is_already_reserved(self):
        self.chat.edit(PHONE, mode=COPILOT)
        source = self.incoming()

        def duplicate(*_):
            self.assertEqual(self.chat.snapshot()['usage']['held'], luna.RESERVE_USD_MICRO)
            with self.assertRaises(Conflict):
                self.chat.suggest(PHONE, source)
            return REPLY

        self.generate.side_effect = duplicate
        self.assertEqual(self.chat.suggest(PHONE, source), REPLY['body'])
        self.generate.assert_called_once()

    def test_auto_fails_closed_if_gateway_unavailable_during_recheck(self):
        self.chat.edit(PHONE, mode=AUTO)
        self.add()
        self.gateway.messages.side_effect = [self.remote, GowaError('Sin conexión.'), self.remote]
        with self.assertRaises(GowaError):
            self.chat.ingest(PHONE)
        self.chat.ingest(PHONE)
        self.generate.assert_called_once()
        self.gateway.send.assert_not_called()

    def test_auto_failure_switches_to_manual_without_retry(self):
        self.chat.edit(PHONE, mode=AUTO)
        self.add()

        self.generate.side_effect = luna.LunaError('Sin respuesta.')
        with patch.object(self.chat.stop, 'wait', side_effect=lambda _: self.chat.stop.set()):
            self.chat.loop()
        self.assertEqual(self.thread()['mode'], MANUAL)
        self.assertTrue(self.thread()['issue'])
        self.chat.ingest(PHONE)
        self.generate.assert_called_once()
        self.gateway.send.assert_not_called()
        self.assertEqual(self.chat.snapshot()['usage']['held'], luna.RESERVE_USD_MICRO)


if __name__ == '__main__':
    unittest.main()
