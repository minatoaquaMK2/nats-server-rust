"""Local, ephemeral, positive JetStream request probes. No remote credentials or connections."""
import json, socket, tempfile, subprocess, struct, time, sys
from pathlib import Path
from contextlib import contextmanager
@contextmanager
def server(binary):
    with tempfile.TemporaryDirectory() as d:
        s=socket.socket();s.bind(('127.0.0.1',0));port=s.getsockname()[1];s.close()
        p=subprocess.Popen([binary,'-a','127.0.0.1','-p',str(port),'-js','-sd',d],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
        try:
            for n in range(300):
                try:c=socket.create_connection(('127.0.0.1',port),timeout=3);break
                except OSError:
                    if p.poll() is not None: raise RuntimeError(p.stderr.read())
                    time.sleep(.01)
            else: raise RuntimeError('timeout')
            f=c.makefile('rb'); assert f.readline().startswith(b'INFO ')
            c.sendall(b'CONNECT {"verbose":false,"pedantic":false,"headers":true,"no_responders":true}\r\nSUB _INBOX.test 1\r\nPING\r\n')
            assert f.readline()==b'PONG\r\n'
            def req(subject,data=None,headers=None):
                if isinstance(data,dict):data=json.dumps(data,separators=(',',':')).encode()
                if data is None:data=b''
                if headers is None:wire=b'PUB '+subject.encode()+b' _INBOX.test '+str(len(data)).encode()+b'\r\n'+data+b'\r\n'
                else:
                    h=b'NATS/1.0\r\n'+b''.join((k+': '+v+'\r\n').encode() for k,v in headers.items())+b'\r\n'
                    wire=b'HPUB '+subject.encode()+b' _INBOX.test '+str(len(h)).encode()+b' '+str(len(h)+len(data)).encode()+b'\r\n'+h+data+b'\r\n'
                c.sendall(wire)
                while True:
                    line=f.readline()
                    if line==b'PING\r\n':c.sendall(b'PONG\r\n');continue
                    if line.startswith((b'MSG ',b'HMSG ')):break
                    raise RuntimeError(line)
                fields=line.strip().split(b' ');body=f.read(int(fields[-1]));assert f.read(2)==b'\r\n'
                h=int(fields[-2]) if fields[0]==b'HMSG' else 0
                r=fields[3] if len(fields)==(6 if h else 5) else None
                try:j=json.loads(body[h:])
                except ValueError:j=body[h:]
                return j,r.decode() if r else None,body[:h]
            yield req
            c.close()
        finally:
            p.terminate()
            try:p.wait(timeout=3)
            except subprocess.TimeoutExpired:p.kill();p.wait()
def sequence(req):
    def get(subject,p=None,h=None):
        j,r,head=req(subject,p,h);print(subject,repr(j),r,head);return j,r,head
    A='$JS.API.'
    get(A+'INFO')
    get(A+'STREAM.INFO.MISSING')
    get(A+'STREAM.CREATE.A',{'name':'A','subjects':['foo.*']})
    get(A+'STREAM.CREATE.A',{'name':'A','subjects':['foo.*']})
    get(A+'STREAM.CREATE.B',{'name':'B','subjects':['foo.bar']})
    get(A+'STREAM.CREATE.C',{'name':'C','storage':'memory'})
    get('foo.bar',b'hello')
    get('foo.baz',b'hey',{'Nats-Msg-Id':'i1'})
    get('foo.baz',b'hey',{'Nats-Msg-Id':'i1'})
    for s,v in [('STREAM.INFO.A',{}),('STREAM.LIST',{}),('STREAM.NAMES',{}),('STREAM.NAMES',{'subject':'foo.bar'}),('STREAM.MSG.GET.A',{'seq':2}),('STREAM.MSG.GET.A',{'seq':1000}),('CONSUMER.INFO.A.D',{}),('CONSUMER.CREATE.A.D',{'stream_name':'A','config':{'durable_name':'D','ack_policy':'explicit'}}),('CONSUMER.INFO.A.D',{}),('CONSUMER.LIST.A',{}),('CONSUMER.NAMES.A',{})]:
        get(A+s,v)
    _,ack,_=get(A+'CONSUMER.MSG.NEXT.A.D',{'batch':1,'no_wait':True})
    if ack: get(ack,b'+ACK')
    get(A+'CONSUMER.INFO.A.D',{})
    get(A+'CONSUMER.MSG.NEXT.A.D',{'batch':1,'no_wait':True})
    get(A+'CONSUMER.MSG.NEXT.A.D',{'batch':1,'no_wait':True})
    get(A+'CONSUMER.DELETE.A.D')
    get(A+'STREAM.PURGE.A')
    get(A+'STREAM.INFO.A')
    get(A+'STREAM.DELETE.A')
    get(A+'STREAM.DELETE.A')
if __name__=='__main__':
 with server(sys.argv[1]) as req:sequence(req)
