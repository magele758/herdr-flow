import unittest
from pathlib import Path
from hflow.comms import EventComms
from hflow.contracts import EventEnvelope, Briefing

class FakeLedger:
    def __init__(self): self.events=[]; self.acks=set(); self.attempts=[]
    def append_event(self, run_id, typ, actor, **kw):
        eid=kw.get('event_id') or f'e{len(self.events)+1}'
        for e in self.events:
            if e.event_id == eid: return e
        e=EventEnvelope(run_id,len(self.events)+1,eid,typ,'',actor,task_id=kw.get('task_id',''),attempt_id=kw.get('attempt_id',''),to=kw.get('to',''),subject_sha=kw.get('subject_sha',''),in_reply_to=kw.get('in_reply_to',''),payload_ref=kw.get('payload_ref',''),payload=kw.get('payload') or {})
        self.events.append(e); return e
    def list_events(self, run_id, after_seq=0, event_types=None, task_id=None, to=None, subject_sha=None, limit=500):
        return [e for e in self.events if e.seq>after_seq and (not event_types or e.type in event_types) and (task_id is None or e.task_id==task_id) and (to is None or e.to==to) and (subject_sha is None or e.subject_sha==subject_sha)][:limit]
    def list_attempts(self, run_id): return self.attempts
    def save_briefing(self,b): return Path('/briefing.json')
    def ack_event(self,r,e,a): self.acks.add((r,e,a))
    def is_event_acked(self,r,e,a): return (r,e,a) in self.acks

class CommsTests(unittest.TestCase):
    def setUp(self): self.ledger=FakeLedger(); self.comms=EventComms(self.ledger,hc_wakeup_fn=lambda *_:False)
    def test_mention_persisted_and_replay(self):
        self.ledger.attempts=[{'task_id':'worker','status':'running','terminal_id':'t1'}]
        e=self.comms.send_mention('r',actor='a',to='worker',text='hello')
        self.assertEqual(self.ledger.events[0].event_id,e.event_id)
        self.assertEqual(self.comms.wait_for('r',for_event='mention',after_seq=0,timeout_secs=0).events[0].event_id,e.event_id)
    def test_validation_and_limit(self):
        with self.assertRaises(ValueError): self.comms.send_mention('r',actor='a',to='',text='x')
        c=EventComms(self.ledger,hc_wakeup_fn=lambda *_:False,max_mentions_per_attempt=1)
        c.send_mention('r',actor='a',to='b',text='x',attempt_id='a',wakeup=False)
        with self.assertRaises(ValueError): c.send_mention('r',actor='a',to='b',text='x',attempt_id='a',wakeup=False)
    def test_quorum_dedup_and_heterogeneous(self):
        for actor,family in [('a','x'),('a','y'),('b','y')]:
            self.ledger.append_event('r','verdict.submitted',actor,payload={'decision':'pass','model_family':family})
        result=self.comms.wait_for('r',for_event='verdict',quorum=2,require_heterogeneous=True,timeout_secs=0)
        self.assertEqual(result.status,'matched'); self.assertEqual(len(result.events),2)
    def test_timeout_impossible_and_any(self):
        x=self.ledger.append_event('r','note.added','a')
        self.assertEqual(self.comms.wait_for('r',for_event='any',timeout_secs=0).status,'matched')
        timeout=self.comms.wait_for('z',for_event='mention',timeout_secs=0)
        self.assertEqual((timeout.status,timeout.cursor),('timeout',0))
        self.ledger.append_event('r','run.finished','a')
        self.assertEqual(self.comms.wait_for('r',for_event='mention',timeout_secs=0).status,'impossible')
    def test_merge_pr_separate_and_idempotent(self):
        one=self.comms.announce_merge('r',operation_id='op',target_ref='main',before_sha='a',after_sha='b',included_tasks=[] ,notify_active=False)
        two=self.comms.announce_merge('r',operation_id='op',target_ref='main',before_sha='a',after_sha='b',included_tasks=[],notify_active=False)
        self.assertEqual(one.event_id,two.event_id)
        pr=self.comms.announce_pr('r',operation_id='p',target_ref='main',work_branch='w',pr_url='url',verified_sha='b')
        self.assertEqual(pr.type,'pr.opened'); self.assertEqual(len(self.ledger.events),2)
    def test_briefing_and_ack_idempotent(self):
        b=Briefing(run_id='r',task_id='t',attempt_id='a',role='worker',mode='solo',base_sha='sha',target_ref='main',objective='x')
        _, e=self.comms.publish_briefing(b)
        self.assertEqual(e.type,'briefing.ready')
        sent=self.comms.send_mention('r',actor='a',to='b',text='x',wakeup=False)
        ack=self.comms.ack_mention('r',sent.event_id,actor='b')
        self.assertEqual(self.comms.ack_mention('r',sent.event_id,actor='b').event_id,ack.event_id)

if __name__ == '__main__': unittest.main()
