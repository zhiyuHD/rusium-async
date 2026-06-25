"""Test SSL with local server (self-signed cert)."""
import sys, os, socket, threading, time, ssl

from rusium._compat import run, sleep

import tempfile, subprocess
cert_dir = tempfile.mkdtemp()
cert_file = os.path.join(cert_dir, 'cert.pem')
key_file = os.path.join(cert_dir, 'key.pem')
subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-keyout', key_file,
                '-out', cert_file, '-days', '1', '-nodes', '-subj', '/CN=localhost'],
               capture_output=True, check=True)
# Combine cert and key into one PEM file for load_cert_chain
combined_file = os.path.join(cert_dir, 'combined.pem')
with open(combined_file, 'wb') as f:
    f.write(open(cert_file, 'rb').read())
    f.write(open(key_file, 'rb').read())
cert_file = combined_file  # Combined PEM (cert + key) for load_cert_chain

HOST = "127.0.0.1"
PORT = 18443

# Server
stop_server = threading.Event()

def run_server():
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert_file)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((HOST, PORT))
    s.listen(5)
    s.settimeout(0.5)
    
    while not stop_server.is_set():
        try:
            conn, addr = s.accept()
            ssl_conn = ctx.wrap_socket(conn, server_side=True)
            data = ssl_conn.recv(1024)
            ssl_conn.sendall(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
            ssl_conn.close()
        except socket.timeout:
            continue
        except:
            pass
    s.close()

srv = threading.Thread(target=run_server, daemon=True)
srv.start()
time.sleep(0.1)

class Proto:
    def __init__(self):
        self.data = b""
        self.transport = None
    def connection_made(self, t):
        self.transport = t
        sys.stderr.write("[proto] connection_made\n"); sys.stderr.flush()
    def data_received(self, d):
        self.data += d
        sys.stderr.write(f"[proto] data_received: {len(d)} bytes\n"); sys.stderr.flush()
    def eof_received(self): return False
    def connection_lost(self, e): sys.stderr.write(f"[proto] connection_lost: {e}\n"); sys.stderr.flush()

async def test():
    import asyncio
    loop = asyncio.get_running_loop()
    
    ctx = ssl.create_default_context(cafile=cert_file)
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    
    transport, protocol = await loop.create_connection(
        Proto, HOST, PORT, ssl=ctx,
    )
    sys.stderr.write(f"[test] connected via {type(transport).__name__}\n"); sys.stderr.flush()

    sys.stderr.write("[test] writing request...\n"); sys.stderr.flush()
    transport.write(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
    await transport.drain()
    sys.stderr.write("[test] request sent, waiting for response...\n"); sys.stderr.flush()
    await sleep(3)
    sys.stderr.write(f"[test] received {len(protocol.data)} bytes\n"); sys.stderr.flush()
    transport.close()
    
    if b"200 OK" in protocol.data:
        print(f"OK: {len(protocol.data)} bytes, HTTP 200")
    else:
        print(f"UNEXPECTED: {protocol.data[:100]!r}")

try:
    run(test())
except Exception as e:
    import traceback
    traceback.print_exc()
finally:
    stop_server.set()
