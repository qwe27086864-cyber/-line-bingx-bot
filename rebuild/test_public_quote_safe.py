import io,json,unittest,urllib.error
from rebuild.public_quote_safe import SafeTape
P="/openApi/swap/v2/quote/ticker"
class FakeClock:
    def __init__(self):self.t=0
    def now(self):return self.t
    def sleep(self,s):self.t+=s
class Response:
    def __init__(self,x):self.b=io.BytesIO(json.dumps(x).encode())
    def __enter__(self):return self.b
    def __exit__(self,*args):pass
class Opener:
    def __init__(self,items):self.items=list(items);self.calls=[]
    def open(self,req,timeout):
        self.calls.append((req.full_url,req.get_method(),timeout))
        x=self.items.pop(0)
        if isinstance(x,Exception):raise x
        return Response(x)
OK={"code":0,"data":[{"symbol":"TEST-USDT","lastPrice":"1"}]}
class QuoteTests(unittest.TestCase):
    def make(self,items,total=20,frame=4):
        c=FakeClock();o=Opener(items);t=SafeTape({P},{"TEST-USDT"},15,total,frame,ValueError,
            opener=o,clock=c.now,sleep=c.sleep,emit=lambda *a,**kw:None)
        return t,c,o
    def test_system_busy_retries_once_and_shares_exact_quote(self):
        t,c,o=self.make([{"code":100500},OK]);a=t(P);b=t(P)
        self.assertEqual(a,b);self.assertEqual(t.requests,2);self.assertEqual(t.errors,0)
        self.assertEqual(t.recovered,1);a[0]["data"].clear();self.assertEqual(t(P),b)
        self.assertTrue(all(x[1]=="GET" and x[0].startswith("https://open-api.bingx.com") for x in o.calls))
    def test_rate_limit_circuit_breaker_and_unknown_never_retry(self):
        for code in (100410,109429,109425,109400,999999):
            t,c,o=self.make([{"code":code},OK])
            for _ in range(2):
                with self.assertRaises(RuntimeError):t(P)
            self.assertEqual(len(o.calls),1);self.assertEqual(t.errors,1)
    def test_http_429_never_retry(self):
        t,c,o=self.make([urllib.error.HTTPError("url",429,"",{"Retry-After":"1"},None),OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1)
    def test_http_503_respects_short_retry_after(self):
        t,c,o=self.make([urllib.error.HTTPError("url",503,"",{"Retry-After":"2"},None),OK])
        t(P);self.assertEqual(c.t,2);self.assertEqual(t.recovered,1)
    def test_long_retry_after_aborts_without_second_call(self):
        t,c,o=self.make([urllib.error.HTTPError("url",503,"",{"Retry-After":"300"},None),OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1)
    def test_timeout_recovered_but_persistent_failure_is_fatal(self):
        t,c,o=self.make([TimeoutError(),OK]);t(P);self.assertEqual(t.recovered,1)
        t,c,o=self.make([TimeoutError(),TimeoutError(),OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(t.errors,1);self.assertEqual(len(o.calls),2)
    def test_retry_consumes_frame_and_total_budget(self):
        for total,frame in ((1,4),(20,1)):
            t,c,o=self.make([{"code":100500},OK],total,frame)
            with self.assertRaises(RuntimeError):t(P)
            self.assertEqual(len(o.calls),1);self.assertEqual(t.errors,1)
    def test_no_retry_outside_original_frame(self):
        t,c,o=self.make([{"code":100500},OK]);c.t=14
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1)
    def test_next_frame_fresh_cache_and_no_nonquote(self):
        t,c,o=self.make([OK,OK]);t(P);t.reset();t(P)
        self.assertEqual(t.requests,2)
        with self.assertRaises(ValueError):t("/private/order")
        with self.assertRaises(ValueError):t(P,{"symbol":"OTHER"})
    def test_invalid_payload_not_faked(self):
        t,c,o=self.make([{"code":0},OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1)
if __name__=="__main__":unittest.main(verbosity=2)
