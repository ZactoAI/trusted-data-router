"""The two-relay deployment with real containers: both relays are replaced while a
node's application keeps answering and a stream stays open."""
import hashlib
import http.server
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
FLEET = '''
import http.server, json
class Fleet(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers["content-length"]))
        body = json.dumps({"router_id": "pair", "issuer": "pair", "epoch": "ab" * 16, "from_revision": 0, "revision": 0,
            "revoked_routes": [], "lease_seconds": 30, "member": self.headers["x-fleet-router-member"]}).encode()
        self.send_response(200); self.send_header("content-length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def log_message(self, *a): pass
http.server.ThreadingHTTPServer(("127.0.0.1", 9191), Fleet).serve_forever()
'''


class Application(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        body = self.rfile.read(int(self.headers["content-length"]))
        self.send_response(200)
        self.send_header("content-length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("connection", "close")
        self.end_headers()
        for n in range(10**6):
            if self.server.quiet.is_set():
                return
            self.wfile.write(f"{n}\n".encode())
            time.sleep(.05)

    def log_message(self, *args):
        pass


@unittest.skipUnless(os.environ.get("TRUSTED_ROUTER_PAIR_BINARY"), "set TRUSTED_ROUTER_PAIR_BINARY to a relay binary, "
                     "and TRUSTED_ROUTER_TUNNEL_BINARY to its helper")
class PairTest(unittest.TestCase):
    def test_both_relays_are_replaced_under_an_open_stream(self):
        binary, helper = (Path(os.environ[n]) for n in ("TRUSTED_ROUTER_PAIR_BINARY", "TRUSTED_ROUTER_TUNNEL_BINARY"))
        name = "router-pair-" + secrets.token_hex(4)
        directory = tempfile.TemporaryDirectory(prefix="pair-")
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)

        def run(*command, **options):
            result = subprocess.run([str(x) for x in command], capture_output=True, text=True, **options)
            self.assertEqual(result.returncode, 0, f"{command}: {result.stderr}")
            return result.stdout

        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            port = free.getsockname()[1]
        for part in ("config", "a", "b", "tls", "front", "image"):
            (root / part).mkdir(mode=0o700)
        run("openssl", "genpkey", "-algorithm", "ED25519", "-out", root / "key")
        run("openssl", "pkey", "-in", root / "key", "-pubout", "-out", root / "config/grant-public.pem")
        (root / "config/grant-public.pem").chmod(0o644)
        (root / "config/router-sync.token").write_text("sync")
        run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext",
            "subjectAltName=DNS:localhost,IP:127.0.0.1", "-addext", "basicConstraints=critical,CA:FALSE", "-keyout", root / "tls/key.pem", "-out", root / "tls/fullchain.pem")
        for private in ("key", "config/router-sync.token", "tls/key.pem"):
            (root / private).chmod(0o600)
        shutil.copy(ROOT / "deploy/pair/relays.conf", root / "front/relays.conf")
        shutil.copy(binary, root / "image/trusted-data-router")
        shutil.copy(helper, root / "image/trusted-router-tunnel")
        (root / "image/NOTICE").touch()
        release = dict(l.split("=", 1) for l in Path("/etc/os-release").read_text().split("\n") if "=" in l)
        base = f'{release["ID"]}:{release["VERSION_ID"]}'.replace('"', "")  # the binary is this host's
        dockerfile = (ROOT / "deploy/Dockerfile").read_text().replace("ubuntu:22.04", base)
        (root / "image/Dockerfile").write_text(dockerfile)
        for tag in ("old", "new", "broken"):
            entry = 'ENTRYPOINT ["/bin/false"]\n' if tag == "broken" else ""
            (root / "image/Dockerfile").write_text(dockerfile + f"LABEL version={tag}\n{entry}")
            run("docker", "build", "-q", "-t", f"{name}:{tag}", root / "image")
        env_file = root / "router.env"

        def use(tag):
            env_file.write_text("\n".join(f"{k}={v}" for k, v in {
                "COMPOSE_PROJECT_NAME": name, "TRUSTED_ROUTER_IMAGE": f"{name}:{tag}", "TRUSTED_ROUTER_ISSUER": "pair",
                "TRUSTED_ROUTER_ID": "pair", "TRUSTED_ROUTER_FLEET_URL": "http://127.0.0.1:9191/",
                "TRUSTED_ROUTER_CONFIG": root / "config", "TRUSTED_ROUTER_STATE_A": root / "a",
                "TRUSTED_ROUTER_STATE_B": root / "b", "TRUSTED_ROUTER_FRONT": root / "front",
                "TRUSTED_ROUTER_TLS": root / "tls", "TRUSTED_ROUTER_UID": os.getuid(), "TRUSTED_ROUTER_GID": os.getgid(),
                "TRUSTED_ROUTER_BIND": "127.0.0.1", "TRUSTED_ROUTER_PORT": port}.items()) + "\n")

        compose = ["docker", "compose", "--env-file", env_file, "-f", ROOT / "deploy/pair/docker-compose.yml"]
        processes = []

        def clean():
            for process in processes:
                process.terminate()
                process.wait(timeout=20)
            run("docker", "rm", "-f", f"{name}-fleet")
            run(*compose, "down", "-t", "1")
            run("docker", "rmi", "-f", *(f"{name}:{tag}" for tag in ("old", "new", "broken")))
        use("old")
        self.addCleanup(clean)
        run(*compose, "up", "-d", "net")
        net = run(*compose, "ps", "-q", "net").strip()
        run("docker", "run", "-d", "--name", f"{name}-fleet", "--network", f"container:{net}", "python:3.12-slim",
            "python", "-c", FLEET)
        run(*compose, "up", "-d", "--wait")
        app = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Application)
        app.quiet = threading.Event()
        threading.Thread(target=app.serve_forever, daemon=True).start()
        self.addCleanup(app.shutdown)
        now = int(time.time())
        grant = {"iss": "pair", "aud": "trusted-data-router/v1", "sub": "node", "nbf": now, "exp": now + 290, "purpose": "register",
                 "execution": {"namespace": "n", "workload": "w", "allocation_id": "a", "lease_id": "l", "generation": 1, "node_id": "node"},
                 "service": {"namespace": "n", "workload": "w", "service": "http"},
                 "policy": {"issuer": "pair", "policy_id": "p", "version": 1, "sha256": "ab" * 32}}
        sign = lambda **k: run(binary, "sign", root / "key", input=json.dumps({**grant, **k})).strip()
        access = sign(purpose="access", sub="user")

        def node(service, relays=("/relay/a", "/relay/b")):
            """Its route, and its tunnel to each of `relays`."""
            service = {**grant["service"], "service": service}
            identity = json.dumps([grant["iss"], grant["execution"], service], separators=(",", ":"))
            route = hashlib.sha256(identity.encode()).hexdigest()  # as Grant::route_id
            token = root / f"register-{service['service']}"
            token.write_text(sign(service=service))
            token.chmod(0o600)
            started = [subprocess.Popen(
                [binary, "connect", f"wss://localhost:{port}{relay}/v1/connect/{route}", f"127.0.0.1:{app.server_port}", token],
                env={**os.environ, "SSL_CERT_FILE": str(root / "tls/fullchain.pem")}) for relay in relays]
            processes.extend(started)
            return route, started

        route, _ = node("http")
        _, deleted = node("deleted")
        tls = ssl.create_default_context(cafile=root / "tls/fullchain.pem")

        def ask(data=None, method=None):
            request = urllib.request.Request(f"https://localhost:{port}/v1/http/{route}/x", data=data, method=method,
                                             headers={"x-trusted-access": access})
            try:
                return urllib.request.urlopen(request, timeout=10, context=tls)
            except urllib.error.HTTPError as error:
                # The front answers with a page, a relay with nothing.
                logs = subprocess.run([*map(str, compose), "logs", "--tail", "20"], capture_output=True, text=True).stdout
                raise AssertionError(f"{error}: {error.read()[:200]!r}\n{logs}") from error

        def tunnels(relay):
            status = subprocess.run([*map(str, compose), "exec", "-T", f"relay-{relay}", "curl", "-fsS",
                                     f"http://127.0.0.{'ab'.index(relay) + 1}:7800/statusz"], capture_output=True, text=True)
            return json.loads(status.stdout or "{}").get("tunnels")

        deadline = time.monotonic() + 60
        while [tunnels("a"), tunnels("b")] != [2, 2]:
            self.assertLess(time.monotonic(), deadline, "each application has a tunnel to each relay")
            time.sleep(.5)
        # A node that names no relays keeps to relay a, with every renewal.
        unnamed, connected = node("unnamed", [""])
        while tunnels("a") != 3:
            self.assertLess(time.monotonic(), deadline, "the node has a tunnel to relay a")
            time.sleep(.5)
        renewal = urllib.request.Request(f"https://localhost:{port}/v1/connect/{unnamed}/renew", method="POST",
                                         headers={"authorization": f"Bearer {(root / 'register-unnamed').read_text()}"})
        for _ in range(10):
            self.assertEqual(urllib.request.urlopen(renewal, timeout=10, context=tls).status, 204)
        self.assertEqual(tunnels("b"), 2)
        connected[0].terminate()
        while tunnels("a") != 2:
            self.assertLess(time.monotonic(), deadline, "its tunnel is gone")
            time.sleep(.5)
        with self.assertRaises(urllib.error.HTTPError) as hidden:
            urllib.request.urlopen(f"https://localhost:{port}/statusz", context=tls)
        self.assertEqual(hidden.exception.code, 404)
        done, failed, asked, longest = threading.Event(), [], [0], [0.0]

        def caller():
            while not done.is_set():
                body, start = secrets.token_bytes(2000), time.monotonic()
                try:
                    if ask(body).read() != body:
                        failed.append("another body")
                except Exception as error:
                    failed.append(repr(error))
                asked[0] += 1
                longest[0] = max(longest[0], time.monotonic() - start)

        callers = [threading.Thread(target=caller) for _ in range(4)]
        streams = [ask() for _ in range(4)]  # some on each relay
        read, broken = [0] * 4, []

        def reader(i):
            try:
                for line in streams[i]:
                    if int(line) != read[i]:
                        broken.append((i, line))
                    read[i] += 1
            except Exception as error:
                broken.append((i, repr(error)))
        readers = [threading.Thread(target=reader, args=(i,)) for i in range(4)]
        for thread in callers + readers:
            thread.start()

        def upgrade():
            return subprocess.Popen(["bash", str(ROOT / "deploy/pair/upgrade.sh"), str(env_file)], text=True,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env={**os.environ, "TUNNEL_WAIT": "30"})

        def finish(process, succeeds):
            output = process.communicate(timeout=120)[0]
            self.assertEqual(process.returncode == 0, succeeds, output)
            return output

        def relays(what):
            return [run("docker", "inspect", "-f", what, run(*compose, "ps", "-aq", f"relay-{r}").strip()).strip() for r in "ab"]
        version, start = '{{index .Config.Labels "version"}}', "{{.State.StartedAt}}"
        served = root / "front/relays.conf"
        try:
            use("new")
            process = upgrade()
            time.sleep(8)  # relay a waits for its streams, which go on
            self.assertIsNone(process.poll())
            before = list(read)
            for tunnel in deleted:  # an application that goes meanwhile is not waited for
                tunnel.terminate()
                tunnel.wait(timeout=20)
            time.sleep(1)
            self.assertTrue(all(b > a for a, b in zip(before, read)), (before, read))
            self.assertEqual((failed, broken), ([], []))
            app.quiet.set()  # they end by themselves, and the upgrade goes on
            output = finish(process, True)
            self.assertEqual(relays(version), ["new", "new"])
            # An upgrade that was interrupted left relay b out; the next one takes it back.
            both, started = served.read_text(), relays(start)
            served.write_text(both.replace("127.0.0.2:7800 max_fails=0", "127.0.0.2:7800 max_fails=0 down"))
            finish(upgrade(), True)
            self.assertEqual((served.read_text(), relays(start)), (both, started))
            use("broken")
            served.parent.chmod(0o500)  # nothing is stopped that the front can't leave out
            finish(upgrade(), False)
            self.assertEqual(relays(start), started)
            served.parent.chmod(0o700)
            output += finish(upgrade(), False)
            self.assertEqual((relays(version), served.read_text()), (["new", "new"], both), output)
        finally:
            done.set()
            app.quiet.set()
            for thread in callers + readers:
                thread.join(timeout=20)
        self.assertEqual((failed, broken), ([], []))
        # The front crashes: Docker starts it again, on the network the relays are on.
        front = run(*compose, "ps", "-q", "front").strip()
        os.kill(int(run("docker", "inspect", "-f", "{{.State.Pid}}", front)), signal.SIGKILL)

        def back():
            deadline = time.monotonic() + 60
            while True:
                try:
                    return self.assertEqual(ask(b"back").read(), b"back")
                except (AssertionError, OSError) as error:
                    states = run("docker", "ps", "-a", "--filter", f"name={name}", "--format", "{{.Names}} {{.Status}}")
                    self.assertLess(time.monotonic(), deadline, f"{error}\n{states}")
                    time.sleep(.5)
        back()
        # So does everything after a restart of the host, in whatever order Docker starts it.
        for _ in range(int(os.environ.get("TRUSTED_ROUTER_DOCKER_RESTARTS", 0))):
            run("sudo", "systemctl", "restart", "docker")
            run("docker", "start", f"{name}-fleet")
            restarted = time.monotonic()
            back()
            while [tunnels("a"), tunnels("b")] != [1, 1]:
                states = run("docker", "ps", "-a", "--filter", f"name={name}", "--format", "{{.Names}} {{.Status}}")
                self.assertLess(time.monotonic(), restarted + 90, f"both relays are back\n{states}")
                time.sleep(.5)
            print(f"both relays serve {time.monotonic() - restarted:.0f} s after a restart of Docker")
        print(f"\n{output}{asked[0]} requests, none failed, longest {longest[0]:.2f} s")


if __name__ == "__main__":
    unittest.main()
