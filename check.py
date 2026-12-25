"""Run an isolated local HTTP service with a throwaway database."""
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx


def check(c, db):
    def post(path, **body):
        r = c.post(path, json=body)
        r.raise_for_status()
        return r.json()

    def show(n):
        return '/shows/' + str(post('/shows', capacity=n, ttl=300)['id'])

    def order(s, token):
        return c.post(s+'/orders', json=dict(token=token, buyer=token))

    def pay(oid, ref):
        return post(f'/orders/{oid}/payments', ref=ref)

    def audit(s):
        data = c.get(s).json()
        assert data['inventory_ok'] and data['payments_ok'], data
        return data

    assert 'TicketLab' in c.get('/').text
    assert c.post('/shows', json=dict(capacity=-1, ttl=1)).status_code == 422
    with ThreadPoolExecutor(20) as pool:
        for i in range(3):
            s = show(10)
            results = list(pool.map(lambda j: order(s, str(j)), range(100)))
            codes = [r.status_code for r in results]
            assert codes.count(200) == 10 and codes.count(409) == 90
            assert all(r.json()['detail']=='售罄' for r in results if r.status_code==409)
            data = audit(s)
            assert len(data['orders']) == 10 and data['left_count'] == 0
            print(f'round {i+1}: 100 requests / 20 workers / 10 orders / 90 sold out')

        s = show(2)
        ids = {r.json()['id'] for r in pool.map(lambda _: order(s,'alice'), range(20))}
        assert len(ids) == 1 and audit(s)['left_count'] == 1
        a = ids.pop()
        assert c.post(s+'/orders', json=dict(token='alice',buyer='bob')).status_code==409
        b = order(s,'bob').json()['id']
        callbacks = list(pool.map(lambda _: pay(a,'same'), range(20)))
        assert all(r['result']=='ACCEPTED' for r in callbacks)
        assert len(audit(s)['receipts']) == 1
        assert c.post(f'/orders/{b}/payments',json=dict(ref='same')).status_code==409
        assert pay(a,'second')['result']=='REFUND_PENDING'
        print('20 retries -> 1 order; 20 callbacks -> 1 receipt; conflicts OK')

        # Move only the test deadline, without sleeping or changing the system clock.
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE orders SET expires=0 WHERE id=?", (b,))
        conn.close()
        futures = [pool.submit(pay,b,'late'), pool.submit(post,s+'/release')]
        assert futures[0].result()['result']=='REFUND_PENDING'
        futures[1].result()
        assert post(s+'/release')['released']==0
        assert audit(s)['left_count']==1
        assert order(s,'new').status_code==200 and audit(s)['left_count']==0
        print('late callback + cleanup: released once; replacement order OK')

    def ledger():
        return c.get('/reconcile').json()

    def step(mode):
        return post('/refunds/step', mode=mode)

    def due():
        # Advance leases only inside the throwaway database.
        with sqlite3.connect(db) as cx:
            cx.execute("UPDATE refunds SET due=0 WHERE status='READY'")
        cx.close()

    def diagnose(ref):
        r = c.get(f'/refunds/{ref}/diagnosis')
        r.raise_for_status()
        return r.json()

    assert diagnose('late')['diagnosis']=='waiting'
    assert not Path(db+'.channel.db').exists()
    assert c.get('/refunds/absent/diagnosis').status_code==404
    assert ledger()['waiting']==['late','second']
    lost = step('lost_ack')
    assert lost['applied']==1 and ledger()['unconfirmed']==[lost['ref']]
    for _ in range(2):
        assert diagnose(lost['ref'])==dict(ref=lost['ref'],status='READY',attempt=1,
                                           settled=True,diagnosis='unconfirmed')
    assert ledger()['unconfirmed']==[lost['ref']]
    assert step('ok')['applied']==1
    assert step('ok')['result']=='idle'
    due()
    with ThreadPoolExecutor(8) as pool:
        claims=list(pool.map(step,['ok']*8))
    assert sum(r['result']=='DONE' and r['applied']==0 for r in claims)==1
    assert sum(r['result']=='idle' for r in claims)==7
    assert ledger()==dict(local_count=2,channel_count=2,unconfirmed=[],missing=[],unknown=[],waiting=[])
    print('lost ack + 8 competing workers -> 1 deduplicated confirmation; 2/2 matched')
    assert pay(a,'crash')['result']=='REFUND_PENDING'
    # Exit this disposable child after the channel COMMIT, before local confirmation.
    child = """
import os, app, settlement
original = settlement.refund
def stop_after_commit(path, ref):
    assert ref == 'crash' and original(path, ref) == 1
    os._exit(72)
settlement.refund = stop_after_commit
app.deliver()
"""
    def worker(code):
        return subprocess.run([sys.executable, '-c', code], cwd=Path(__file__).parent,
                              env=dict(os.environ, TICKET_DB=db), timeout=20).returncode

    assert worker(child)==72 and ledger()['unconfirmed']==['crash']
    time.sleep(5.1)
    assert worker("import app; assert app.deliver()==dict(ref='crash',result='DONE',applied=0)")==0
    assert ledger()['unconfirmed']==[] and ledger()['channel_count']==3
    print('worker exit 72 after channel commit; new process recovered without a duplicate')
    assert pay(a,'slow')['result']=='REFUND_PENDING'
    # Inject a second lease between the first channel commit and its local ACK.
    race = """
import app, settlement
original = settlement.refund
def delay(path, ref):
    applied = original(path, ref)
    assert applied == 1 and ref == 'slow'
    with app.transaction() as conn:
        conn.execute("UPDATE refunds SET due=0 WHERE ref='slow'")
    settlement.refund = original
    assert app.deliver()['result']=='DONE'
    return applied
settlement.refund = delay
assert app.deliver()['result']=='stale'
"""
    assert worker(race)==0
    assert any(f['ref']=='slow' and f['status']=='DONE' and f['attempt']==2
               for f in audit(s)['refunds'])
    print('expired lease: late acknowledgement rejected; newer confirmation preserved')
    assert pay(a,'broken')['result']=='REFUND_PENDING'
    for expected in ['READY','READY','REVIEW']:
        assert step('timeout')['result']==expected
        assert step('ok')['result']=='idle'
        due()
    assert ledger()['waiting']==['broken']
    assert diagnose('broken')['diagnosis']=='review'
    route='/refunds/broken/retry'
    assert c.post(route,json=dict(attempt=3,reason='   ')).status_code==422
    assert c.post(route,json=dict(attempt=2,reason='old version')).status_code==409
    with ThreadPoolExecutor(8) as pool:
        reviews=list(pool.map(lambda _: post(route,attempt=3,reason='verified channel'),range(8)))
    assert sum(not x['replayed'] for x in reviews)==1
    assert len(audit(s)['reviews'])==1
    assert post(route,attempt=3,reason='  verified channel  ')['replayed']
    conflict = dict(attempt=3, reason='different evidence')
    assert c.post(route,json=conflict).status_code==409
    assert diagnose('broken')['status']=='READY'
    assert step('timeout')['result']=='READY'
    due()
    assert step('ok')['result']=='DONE'
    assert post(route,attempt=3,reason='verified channel')['replayed']
    assert c.post(route,json=conflict).status_code==409
    assert [v['reason'] for v in audit(s)['reviews']]==['verified channel']
    assert diagnose('broken')['status']=='DONE'
    print('review reason conflict rejected before and after completion')
    assert step('ok')['result']=='idle' and ledger()['waiting']==[]
    print('8 review retries -> 1 audit entry; fresh retry budget; stale replay harmless')
    with sqlite3.connect(db+'.channel.db') as cx:
        cx.execute("UPDATE settled SET ref='unexpected' WHERE ref='late'")
    cx.close()
    assert ledger()['missing']==['late'] and ledger()['unknown']==['unexpected']
    assert diagnose('late')['diagnosis']=='missing'
    assert diagnose('unexpected')['diagnosis']=='unknown'
    assert diagnose('broken')['diagnosis']=='matched'
    print('read-only refund diagnosis: six cases and absent ref OK')
    print('retry backoff, manual review and channel differences OK')
    with sqlite3.connect(db) as cx:
        cx.execute("""CREATE TRIGGER block_task BEFORE INSERT ON refunds
                   BEGIN SELECT RAISE(ABORT,'task failure'); END""")
    cx.close()
    assert c.post(f'/orders/{a}/payments',json=dict(ref='abort')).status_code==500
    assert not any(r['ref']=='abort' for r in audit(s)['receipts'])
    print('task failure -> receipt rolled back')

    s = show(1)
    with sqlite3.connect(db) as conn:
        conn.execute("""CREATE TRIGGER fail BEFORE INSERT ON orders
                        BEGIN SELECT RAISE(ABORT,'injected'); END""")
    conn.close()
    assert order(s,'fail').status_code==500
    assert audit(s)['left_count']==1
    print('injected insert failure -> HTTP 500; inventory rolled back')
    with sqlite3.connect(db) as conn:
        conn.execute("UPDATE shows SET left_count=0 WHERE id=?", (int(s.split('/')[-1]),))
    conn.close()
    assert not c.get(s).json()['inventory_ok']
    with sqlite3.connect(db+'.channel.db') as cx:
        cx.execute("ALTER TABLE settled RENAME TO unavailable")
    cx.close()
    assert c.get('/refunds/broken/diagnosis').status_code==503
    print('deliberate discrepancy detected; PASS')


if __name__ == '__main__':
    if not __debug__:
        sys.exit('Run without -O')
    with tempfile.TemporaryDirectory() as tmp:
        db = str(Path(tmp)/'isolated.db')
        with socket.socket() as sock:
            sock.bind(('127.0.0.1',0))
            port = sock.getsockname()[1]
        proc = subprocess.Popen([sys.executable,'-m','uvicorn','app:app','--port',str(port),
                                 '--log-level','critical'], cwd=Path(__file__).parent,
                                env=dict(os.environ,TICKET_DB=db))
        try:
            with httpx.Client(base_url=f'http://127.0.0.1:{port}', trust_env=False, timeout=20) as c:
                for _ in range(100):
                    if proc.poll() is not None:
                        raise RuntimeError('server failed')
                    try:
                        if c.get('/openapi.json').is_success:
                            break
                    except httpx.ConnectError:
                        time.sleep(.05)
                check(c, db)
        finally:
            proc.terminate()
            proc.wait()
