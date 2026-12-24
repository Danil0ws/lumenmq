#!/usr/bin/env python3
"""1k idle connections + fetch latency p50/p99 against native protocol."""
import os, socket, statistics, struct, subprocess, sys, tempfile, time, urllib.request
ROOT=os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN=os.environ.get("LUMENMQ_BIN",os.path.join(ROOT,"target/release/lumenmq"))
def frame(s,header,payload=b""):
    data=header.encode()+b"\n"+payload; s.sendall(struct.pack(">I",len(data))+data)
    n=struct.unpack(">I",s.recv(4))[0]; buf=b""
    while len(buf)<n: buf+=s.recv(n-len(buf))
    return buf
def main():
    d=tempfile.mkdtemp(); cfg=os.path.join(d,"c.toml")
    open(cfg,"w").write(f'data_dir="{d}/data"\n[[listeners]]\nname="n"\nbind="127.0.0.1:19092"\nprotocol="lumen"\ntls="off"\nauth="none"\n[[listeners]]\nname="a"\nbind="127.0.0.1:19090"\nprotocol="http"\ntls="off"\nauth="none"\n')
    p=subprocess.Popen([BIN,"--config",cfg],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    try:
        for _ in range(100):
            try: urllib.request.urlopen("http://127.0.0.1:19090/healthz",timeout=1); break
            except Exception: time.sleep(.1)
        s=socket.create_connection(("127.0.0.1",19092)); frame(s,"CREATE bench 1")
        for i in range(200): frame(s,"PRODUCE bench 0 0",f"msg-{i}".encode())
        conns=[socket.create_connection(("127.0.0.1",19092)) for _ in range(1000)]
        rss=int(open(f"/proc/{p.pid}/status").read().split("VmRSS:")[1].split()[0])//1024
        lat=[]
        for c in conns[::10]:
            t=time.perf_counter(); frame(c,"FETCH bench 0 0 100"); lat.append((time.perf_counter()-t)*1000)
        lat.sort(); p50=lat[len(lat)//2]; p99=lat[int(len(lat)*.99)]
        print(f"connections=1000 rss_mb={rss} fetch_p50_ms={p50:.2f} fetch_p99_ms={p99:.2f} samples={len(lat)}")
        for c in conns: c.close()
    finally: p.terminate()
if __name__=="__main__": main()
