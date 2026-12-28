"""CI-only HTTP model server: intentional bad proposal then two repairs.
Not an LLM or evidence of model intelligence. No credentials, no egress.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json


class Fixture(BaseHTTPRequestHandler):
    def do_POST(self):
        try:
            size=int(self.headers["Content-Length"])
            assert 0<size<512*1024
            body=json.loads(self.rfile.read(size))
            assert self.path=="/v1/responses" and "Authorization" not in self.headers
            assert body["model"]=="fixture-merge-model" and body["store"] is False
            assert body["text"]["format"]["strict"] is True and "tools" not in body
            data=json.loads(body["input"])
            files={f["path"]:f for f in data["files"]}
            assert set(files)=={"calculation.py"}
            file=files["calculation.py"]
            assert "return x + 1" in " ".join(file["parents"])
            assert "return x * 2" in " ".join(file["parents"])
            round_=data["round"]
            if round_==0:
                assert data["conflict"] and "<<<<<<< " in file["candidate"]
                source="def calculate(x):\n    return x + 1\n"
            elif round_==1:
                assert data["reason"]=="INTEGRATION_VERIFIER_FAILED"
                source="def calculate(x):\n    return (x + 1) * 2\n"
            elif round_==2:
                assert data["reason"]=="INTEGRATION_REVIEW_REJECTED" and "use named intermediate" in data["feedback"]
                source="def calculate(x):\n    intermediate = x + 1\n    return intermediate * 2\n"
            else:
                raise AssertionError
            proposal={"edits":[{"path":"calculation.py","content":source}]}
            value={"status":"completed","output":[{"type":"message","role":"assistant",
                "content":[{"type":"output_text","text":json.dumps(proposal)}]}]}
            raw=json.dumps(value).encode()
            self.send_response(200);self.send_header("Content-Length",str(len(raw)));self.end_headers()
            self.wfile.write(raw)
        except (AssertionError,ValueError,KeyError,TypeError):
            self.send_error(400)
    def log_message(self,*args):
        pass


if __name__=="__main__":
    ThreadingHTTPServer(("0.0.0.0",8080),Fixture).serve_forever()
