"""Regression tests for integrated causal engine, alerts, and unchanged risk policy."""
import copy, json, os, unittest
from pathlib import Path
from unittest.mock import patch
from tempfile import TemporaryDirectory
import sys
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import market_scanner as m

ROOT=Path(__file__).resolve().parents[1]
FRAMES=[r['replay'] for r in m.iter_audit_rows((ROOT/'audit/market_scan_v2_live_2026-12-24.jsonl').open()) if r.get('replay') and r['replay']['through'][11:16]<='12:51']
BY_TIME={f['through'][11:16]:f for f in FRAMES}
def bars(values):
    t=m.timestamp("2026-12-24T09:15:00+05:30")
    return [m.Bar(t+i*m.MINUTE,*v,0) for i,v in enumerate(values)]
def position():
    t="2026-12-24T10:00:00+05:30"
    return dict(id="test-position",strategy=m.VERSION,delivery="live",forward_test=True,provider="UPSTOX",
                instrument_key="OPT",instrument_type="CE",strike=25350,expiry="2026-12-29",side=1,opened_at=t,
                monitored_through=t,entry_ask=100,entry_estimate=100,entry_spot=25400,stop=25370,
                initial_stop=25370,premium_stop=88,initial_premium_stop=88,target=25420,target2=25460,
                premium_targets=[110,130],reward_risk=[.833,2.5],fraction=1.0,a=20,protection=25375,
                partial="HALF_MANUAL",status="OPEN",quote_at=t,delivery_deadline="2026-12-24T10:03:00+05:30")
def mgmt(time,bid,spot=25425):
    t=m.timestamp("2026-12-24T"+time+":00+05:30")
    return dict(now=t,scan=t,open=m.instant(t.date(),9,15),exit=m.instant(t.date(),15,15),
                bars=[],options=[],warmup={},position_tape={"source":"UPSTOX","key":"OPT","expiry":"2026-12-29",
                  "quote":{"timestamp":m.iso(t),"bid":bid},"spot_quote":{"timestamp":m.iso(t),"last_price":spot}})

class Integration(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.state={};cls.per_time={};cls.events=[]
        for f in FRAMES:
            cls.state,d,a,e=m.process_scan(f,cls.state,m.ScanConfig(mode="replay"))
            cls.per_time[f['through'][11:16]]=(d,a,e)
            cls.events.extend(e)
    def test_original_false_entries_suppressed(self):
        for t in ("09:30","09:36","10:57","11:18","11:39","12:33","12:42"):
            with self.subTest(t=t):self.assertNotEqual(self.per_time[t][0]["decision"],"ENTRY")
    def test_successful_break_retained(self):
        d,a,e=self.per_time['09:48']
        self.assertEqual(d['decision'],'ENTRY');self.assertEqual(d['selected']['strike'],25500)
        self.assertEqual(d['selected']['contract']['leg'],'PE')
        pid=e[0]['position']['id']
        self.assertEqual([v['kind'] for v in self.events if v['position']['id']==pid],['ENTRY','T1','T2'])
    def test_every_entry_has_flow_and_structure(self):
        for t,(d,a,e) in self.per_time.items():
            if d['decision']!='ENTRY':continue
            row=d['selected']
            self.assertTrue(row['flow']['aligned'])
            self.assertTrue(row['setup']['structure_evidence'])
            self.assertGreater(row['participation']['mid_change'],0)
            if row['pattern']=='CONTINUATION':self.assertEqual(row['side'],a['protected'])
            self.assertIn(row['strike'],m.strike_candidates(BY_TIME[t]['listed_grid'],row['spot'],row['side']))
    def test_future_candle_never_used(self):
        f=copy.deepcopy(BY_TIME['09:48'])
        st={}
        for prev in FRAMES:
            if prev['through']>=f['through']:break
            st,_,_,_=m.process_scan(prev,st,m.ScanConfig(mode='replay'))
        _,d0,_,_=m.process_scan(f,st,m.ScanConfig(mode='replay'))
        f['spot_minutes'].append([f['through'],25000,26000,24000,26000,0])
        _,d1,_,_=m.process_scan(f,st,m.ScanConfig(mode='replay'))
        self.assertEqual(d0,d1)
    def test_missing_chain_never_creates_entry(self):
        f=copy.deepcopy(BY_TIME['09:48']);f['chain']=None
        st,d,a,e=m.process_scan(f,{},m.ScanConfig(mode='replay'))
        self.assertFalse(any(x['kind']=='ENTRY' for x in e))
    def test_duplicate_slot_cannot_emit_twice(self):
        st={};f=BY_TIME['09:48']
        for prev in FRAMES:
            if prev['through']>f['through']:break
            st,_,_,_=m.process_scan(prev,st,m.ScanConfig(mode='replay'))
        _,d,_,e=m.process_scan(f,st,m.ScanConfig(mode='replay'))
        self.assertEqual(d['decision'],'DUPLICATE_SCAN');self.assertFalse(any(x['kind']=='ENTRY' for x in e))

class Unit(unittest.TestCase):
    def test_break_requires_two_closes_not_wicks(self):
        self.assertFalse(m.accepted_break(bars([(102,104,95,101),(101,103,92,95)]),100,-1,15))
        self.assertTrue(m.accepted_break(bars([(102,104,95,96),(96,98,90,92)]),100,-1,15))
        self.assertTrue(m.accepted_break(bars([(98,105,96,104),(104,109,103,108)]),100,1,15))
    def test_wrong_continuation_is_rejected(self):
        setup=dict(side=-1,a=20,anchor=120,trigger_level=110,level=120,pattern="CONTINUATION")
        price=dict(protected=1,regime="BULLISH",boxed=False)
        result,reason=m.structure_evidence(setup,bars([(115,120,112,114),(114,115,108,110),(110,112,106,109)]),{},price,109)
        self.assertIsNone(result);self.assertEqual(reason,"STALE_CONTINUATION_DIRECTION")
    def test_double_defence_separate_visits(self):
        tape=bars([(105,108,99,105),(105,120,104,119),(119,121,115,118),(118,119,100,103),(103,114,101,113)])
        self.assertIsNotNone(m.repeated_defence(tape,1,100,18,8))
        self.assertIsNone(m.repeated_defence(bars([(103,105,100,102)]*5),1,100,18,8))
    def test_same_zone_exit_needs_new_structure(self):
        last=dict(side=1,anchor=100,level=100,trigger=107,closed_at="2026-12-24T09:15:00+05:30")
        setup=dict(side=1,a=20,anchor=100,level=100,pattern="CONTINUATION",trigger_level=109)
        self.assertFalse(m.independent_episode(last,setup,bars([(101,103,100,102),(102,109,102,108),(108,120,108,119)])))
    def test_post_t1_floor_and_email_contract(self):
        p=position();state={"position":p,"outbox":[]};events=[]
        m.position_event(state,events,"ENTRY",p,m.timestamp(p['opened_at']),"CONTINUATION",m.timestamp(p['opened_at']))
        msg=m.delivery_message(events[0],"sender@example.com","user@example.com")
        self.assertEqual(msg['Subject'],"NIFTY 25350 CE ENTRY")
        self.assertIn("Entry ask 100",msg.get_content());self.assertIn("Premium T1/T2 [110, 130]",msg.get_content())
        events=[];m.manage_position(mgmt("10:03",114),state,{},m.Rules(),events)
        self.assertEqual([e['kind'] for e in events],["T1"]);self.assertEqual(p["fraction"],.5)
        self.assertEqual(p["premium_stop"],110)
        self.assertEqual(m.delivery_message(events[0],"sender@example.com","user@example.com")['Subject'],"NIFTY 25350 CE T1")
        events=[];m.manage_position(mgmt("10:06",110),state,{},m.Rules(),events)
        self.assertEqual(p['fraction'],0);self.assertEqual(events[0]['kind'],"SL/EXIT")
        self.assertEqual(events[0]["exit_fraction"],.5)
        self.assertEqual(m.delivery_message(events[0],"sender@example.com","user@example.com")['Subject'],"NIFTY 25350 CE SL/EXIT")
    def test_T2_and_stop_notifications(self):
        p=position();state={"position":p,"outbox":[]};events=[]
        m.manage_position(mgmt("10:03",131),state,{},m.Rules(),events)
        self.assertEqual([e['kind'] for e in events],["T1","T2"])
        self.assertEqual(m.delivery_message(events[-1],"sender@example.com","user@example.com")['Subject'],"NIFTY 25350 CE T2")
        p=position();state={"position":p,"outbox":[]};events=[]
        m.manage_position(mgmt("10:03",87),state,{},m.Rules(),events)
        self.assertEqual(events[0]['reason'],"PREMIUM_STOP")
    def test_live_send_mock(self):
        p=position();state={"position":p,"outbox":[]};at=m.timestamp(p['opened_at']);events=[]
        m.position_event(state,events,"ENTRY",p,at,"CONTINUATION",at)
        with TemporaryDirectory() as tmp, patch.dict(os.environ,{"EMAIL_SENDER":"sender@example.com","EMAIL_RECEIVER":"user@example.com","EMAIL_PASSWORD":"fixture-only"}),patch.object(m.smtplib,"SMTP_SSL") as smtp,patch.object(m,"datetime",wraps=m.datetime) as clock:
            clock.now.return_value=at
            client=smtp.return_value.__enter__.return_value;client.send_message.return_value={}
            self.assertEqual(m.stage_alerts(state,"test",at,False),1);self.assertEqual(m.stage_alerts(state,"test",at,True),1)
            self.assertEqual(m.deliver(state,Path(tmp)/"state.json","test"),0);self.assertEqual(m.deliver(state,Path(tmp)/"state.json","test"),0)
            self.assertEqual(client.send_message.call_count,1);self.assertEqual(state["outbox"][0]["status"],"SENT")
    def test_workflow_and_risk_unchanged(self):
        y=(ROOT/'.github/workflows/market-scanner.yml').read_text()
        self.assertIn(m.VERSION,y);self.assertIn("|| '1'",y);self.assertEqual(m.STOP_POINTS,12);self.assertEqual(m.ENGINE_SCHEMA,4)
if __name__=="__main__":unittest.main(verbosity=2)
