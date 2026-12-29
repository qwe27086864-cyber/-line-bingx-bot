"""Bounded, shared, public-only quote retrieval for isolated rehearsals.

No quote is fabricated or substituted. Recover only a known temporary failure
inside the original frame; signal TTL, coverage, comparison and cadence gates
remain unchanged. Rate-limit/blocked/unknown codes terminate the test.
"""
import copy
import json
import socket
import ssl
import time
import urllib.error
import urllib.parse
import urllib.request

class QuoteFailure(RuntimeError):
    def __init__(self,category,code=None,transient=False,delay=.75):
        super().__init__(category+(":"+str(code) if code is not None else ""))
        self.category=category;self.code=code;self.transient=transient;self.delay=delay

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        raise QuoteFailure("redirect_refused")

class SafeTape:
    def __init__(self,allowed,symbols,frame_seconds,total_budget,frame_budget,abort,
                 opener=None,clock=time.monotonic,sleep=time.sleep,emit=print):
        self.allowed=allowed;self.symbols=symbols;self.frame_seconds=frame_seconds
        self.total_budget=total_budget;self.frame_budget=frame_budget;self.abort=abort
        self.opener=opener or urllib.request.build_opener(NoRedirect)
        self.clock=clock;self.sleep=sleep;self.emit=emit;self.requests=0;self.errors=0;self.recovered=0
        self.reset()
    def reset(self):
        self.cache={};self.frame_attempts=0;self.deadline=self.clock()+self.frame_seconds
    def _read(self,path,p):
        if self.requests>=self.total_budget or self.frame_attempts>=self.frame_budget:
            raise QuoteFailure("bounded_request_budget")
        left=self.deadline-self.clock()
        if left<=.5:raise QuoteFailure("frame_deadline")
        self.requests+=1;self.frame_attempts+=1
        url="https://open-api.bingx.com"+path+("?" +urllib.parse.urlencode(p) if p else "")
        req=urllib.request.Request(url,method="GET",headers={"User-Agent":"MarketReadOnlyValidation/1.1","Accept":"application/json"})
        try:
            with self.opener.open(req,timeout=min(6,left-.25)) as r:
                raw=r.read(10_000_001)
            if len(raw)>10_000_000:raise QuoteFailure("oversize")
            try:obj=json.loads(raw)
            except (ValueError,UnicodeError):raise QuoteFailure("invalid_json") from None
            if not isinstance(obj,dict):raise QuoteFailure("invalid_response")
            code=str(obj.get("code"))
            if code!="0":
                # BingX documents only 100500 as temporary system busy here.
                # 100410 rate-limit / 109429 circuit breaker are never retried.
                safe=code if code.isascii() and code.isdigit() and len(code)<=12 else "UNKNOWN"
                raise QuoteFailure("venue_code",safe,transient=safe=="100500")
            if "data" not in obj:raise QuoteFailure("missing_data")
            return obj
        except urllib.error.HTTPError as ex:
            delay=.75
            retry_after=ex.headers.get("Retry-After") if ex.headers else None
            if retry_after is not None:
                # Unknown/HTTP-date Retry-After is not guessed; stop safely.
                try:delay=max(delay,float(retry_after))
                except (ValueError,TypeError):raise QuoteFailure("http_retry_after_unproved",ex.code) from None
                if not 0<=delay<self.frame_seconds:raise QuoteFailure("http_retry_after_outside_frame",ex.code) from None
            raise QuoteFailure("http",ex.code,ex.code in (500,502,503,504),delay) from None
        except urllib.error.URLError as ex:
            reason=ex.reason
            transient=isinstance(reason,(TimeoutError,ConnectionResetError,ConnectionAbortedError))
            if isinstance(reason,ssl.SSLError):transient=False
            raise QuoteFailure("network",type(reason).__name__,transient) from None
        except (TimeoutError,ConnectionResetError,ConnectionAbortedError) as ex:
            raise QuoteFailure("network",type(ex).__name__,True) from None
    def __call__(self,path,p=None,tries=1):
        if path not in self.allowed or set(p or {})-{"symbol","interval","limit"}:
            raise self.abort("non-quote endpoint rejected")
        if p and p.get("symbol") not in self.symbols:
            raise self.abort("symbol outside test universe")
        key=path,tuple(sorted((p or {}).items()))
        if key not in self.cache:
            start=self.clock()
            try:
                try:obj=self._read(path,p)
                except QuoteFailure as exc:
                    self.emit("PUBLIC_QUOTE_DIAGNOSTIC "+json.dumps({"path":path,"symbol":(p or {}).get("symbol"),
                        "category":exc.category,"code":exc.code,"attempt":1,"transient":exc.transient}),flush=True)
                    if not exc.transient or self.deadline-self.clock()<=exc.delay+1:
                        raise
                    self.sleep(exc.delay)
                    obj=self._read(path,p)
                    self.recovered+=1
                    self.emit("PUBLIC_QUOTE_RECOVERED "+json.dumps({"path":path,"symbol":(p or {}).get("symbol"),"attempt":2}),flush=True)
                self.cache[key]=(obj,int((self.clock()-start)*1000))
            except Exception as ex:
                self.errors+=1
                # Record sanitized category even for an unexpected exception.
                category=ex.category if isinstance(ex,QuoteFailure) else type(ex).__name__
                code=ex.code if isinstance(ex,QuoteFailure) else None
                self.emit("PUBLIC_QUOTE_TERMINAL "+json.dumps({"path":path,"symbol":(p or {}).get("symbol"),
                    "category":category,"code":code,"frame_attempts":self.frame_attempts}),flush=True)
                self.cache[key]=RuntimeError("public quote failed: "+category)
        value=self.cache[key]
        if isinstance(value,Exception):raise value
        return copy.deepcopy(value)
