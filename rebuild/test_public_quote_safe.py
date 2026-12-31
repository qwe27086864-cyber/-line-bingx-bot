import io,json,unittest,urllib.error
from rebuild.public_quote_safe import SafeTape
P="/openApi/swap/v2/quote/ticker"
K="/openApi/swap/v3/quote/klines"
KP={"symbol":"TEST-USDT","interval":"1m","limit":20}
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
        c=FakeClock();o=Opener(items);t=SafeTape({P,K},{"TEST-USDT"},15,total,frame,ValueError,
            opener=o,clock=c.now,sleep=c.sleep,emit=lambda *a,**kw:None)
        return t,c,o
    def test_system_busy_retries_once_and_shares_exact_quote(self):
        t,c,o=self.make([{"code":100500},OK]);a=t(P);b=t(P)
        self.assertEqual(a,b);self.assertEqual(t.requests,2);self.assertEqual(t.errors,0)
        self.assertEqual(t.recovered,1);a[0]["data"].clear();self.assertEqual(t(P),b)
        self.assertTrue(all(x[1]=="GET" and x[0].startswith("https://open-api.bingx.com") for x in o.calls))
    def test_kline_internal_error_recovers_same_request_once(self):
        t,c,o=self.make([{"code":109500},OK]);a=t(K,KP);b=t(K,KP)
        self.assertEqual(a,b);self.assertEqual(c.t,1);self.assertEqual(t.recovered,1)
        self.assertEqual(t.errors,0);self.assertEqual(len(o.calls),2)
        self.assertEqual(o.calls[0][:2],o.calls[1][:2]);self.assertEqual(o.calls[0][1],"GET")
        a[0]["data"].clear();self.assertEqual(t(K,KP),b)
    def test_kline_internal_error_persistent_or_followed_by_limit_fails_closed(self):
        for second in (109500,100410,109429,999999):
            t,c,o=self.make([{"code":109500},{"code":second},OK])
            for _ in range(2):
                with self.assertRaises(RuntimeError):t(K,KP)
            self.assertEqual(len(o.calls),2);self.assertEqual(t.errors,1);self.assertEqual(t.recovered,0)
    def test_kline_internal_error_still_counts_all_attempt_budgets(self):
        for total,frame in ((1,4),(20,1)):
            t,c,o=self.make([{"code":109500},OK],total,frame)
            with self.assertRaises(RuntimeError):t(K,KP)
            self.assertEqual(len(o.calls),1);self.assertEqual(t.errors,1)
    def test_internal_error_other_endpoint_not_retried(self):
        t,c,o=self.make([{"code":109500},OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1);self.assertEqual(t.recovered,0)
    def test_late_reset_cannot_extend_original_scheduled_frame(self):
        t,c,o=self.make([{"code":109500},OK]);c.t=13.1;t.reset(deadline=15)
        with self.assertRaises(RuntimeError):t(K,KP)
        self.assertEqual(len(o.calls),1);self.assertEqual(t.deadline,15)
    def test_success_response_after_deadline_is_rejected(self):
        t,c,o=self.make([OK]);raw_open=o.open
        def slow_response(req,timeout):
            response=raw_open(req,timeout);c.t=15;return response
        o.open=slow_response
        with self.assertRaises(RuntimeError):t(K,KP)
        self.assertEqual(t.errors,1);self.assertEqual(t.recovered,0);self.assertEqual(len(o.calls),1)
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
    def test_kline_network_exception_recovers_same_get_once(self):
        t,c,o=self.make([{"code":109701},OK]);a=t(K,KP);b=t(K,KP)
        self.assertEqual(a,b);self.assertEqual(c.t,1);self.assertEqual(t.recovered,1)
        self.assertEqual(t.errors,0);self.assertEqual(t.requests,2)
        self.assertEqual(o.calls[0][:2],o.calls[1][:2]);self.assertEqual(o.calls[0][1],"GET")
    def test_kline_network_exception_persistent_or_followed_by_block_fails_closed(self):
        for second in (109701,100410,109429,109425,999999):
            t,c,o=self.make([{"code":109701},{"code":second},OK])
            for _ in range(2):
                with self.assertRaises(RuntimeError):t(K,KP)
            self.assertEqual(len(o.calls),2);self.assertEqual(t.errors,1);self.assertEqual(t.recovered,0)
    def test_kline_network_exception_respects_both_request_budgets(self):
        for total,frame in ((1,4),(20,1)):
            t,c,o=self.make([{"code":109701},OK],total,frame)
            with self.assertRaises(RuntimeError):t(K,KP)
            self.assertEqual(len(o.calls),1);self.assertEqual(t.errors,1)
    def test_kline_network_exception_does_not_extend_deadline(self):
        t,c,o=self.make([{"code":109701},OK]);c.t=13.1;t.reset(deadline=15)
        with self.assertRaises(RuntimeError):t(K,KP)
        self.assertEqual(len(o.calls),1);self.assertEqual(t.deadline,15)
    def test_network_exception_other_endpoint_not_retried(self):
        t,c,o=self.make([{"code":109701},OK])
        with self.assertRaises(RuntimeError):t(P)
        self.assertEqual(len(o.calls),1);self.assertEqual(t.recovered,0)
if __name__=="__main__":unittest.main(verbosity=2)
