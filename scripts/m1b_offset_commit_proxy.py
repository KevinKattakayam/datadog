#!/usr/bin/env python3
"""Frame-aware Kafka TCP proxy for one OffsetCommit (API key 8) fault.

The response-loss mode forwards the complete request, reads its complete
broker response, records it, then closes the client without returning it.
An independent broker offset query is required to prove acceptance.
"""
import argparse
import asyncio
import json
import struct
from pathlib import Path
from m1b_kafka_protocol import errors as commit_errors

p = argparse.ArgumentParser()
p.add_argument('--listen-port', type=int, required=True)
p.add_argument('--broker-port', type=int, required=True)
p.add_argument('--mode', choices=('drop-request', 'drop-response', 'hold-request', 'pass'), required=True)
p.add_argument('--evidence', type=Path, required=True)
p.add_argument('--ready-file', type=Path)
p.add_argument('--release-file', type=Path)
a = p.parse_args()
fired = False
connections = 0

async def frame(reader):
    header = await reader.readexactly(4)
    length = struct.unpack('>I', header)[0]
    if length > 64 * 1024 * 1024:
        raise ValueError('Kafka frame exceeds 64 MiB fixture bound')
    return header + await reader.readexactly(length)

def record(event):
    with a.evidence.open('a') as out:
        out.write(json.dumps(event, sort_keys=True) + '\n')

async def handle(client_r, client_w):
    global fired, connections
    connections += 1
    conn_id = connections
    broker_r, broker_w = await asyncio.open_connection('127.0.0.1', a.broker_port)
    pending = {}
    close = asyncio.Event()

    async def requests():
        global fired
        try:
            while not close.is_set():
                data = await frame(client_r)
                api_key, version, correlation = struct.unpack('>hhI', data[4:12])
                if api_key == 8 and fired and a.release_file:
                    while not a.release_file.exists():
                        await asyncio.sleep(.05)
                if api_key == 8 and not fired and a.mode == 'drop-request':
                    fired = True
                    record({'mode': a.mode, 'api_key': 8, 'version': version,
                            'correlation': correlation, 'connection': conn_id, 'forwarded': False})
                    close.set()
                    return
                if api_key == 8 and not fired and a.mode == 'hold-request':
                    fired = True
                    record({'mode': a.mode, 'state': 'held', 'api_key': 8,
                            'version': version, 'correlation': correlation, 'connection': conn_id,
                            'forwarded': False})
                    if not a.release_file:
                        raise ValueError('hold-request requires --release-file')
                    while not a.release_file.exists():
                        await asyncio.sleep(.05)
                    record({'mode': a.mode, 'state': 'released', 'api_key': 8,
                            'version': version, 'correlation': correlation, 'connection': conn_id,
                            'forwarded': True})
                pending[correlation] = (api_key, version)
                broker_w.write(data)
                await broker_w.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            close.set()
        except Exception as exc:
            record({'protocol_error': str(exc), 'direction': 'request'})
            close.set()

    async def responses():
        global fired
        try:
            while not close.is_set():
                data = await frame(broker_r)
                correlation = struct.unpack('>I', data[4:8])[0]
                api_key, version = pending.pop(correlation, (-1, -1))
                if api_key == 8 and not fired and a.mode == 'drop-response':
                    fired = True
                    record({'mode': a.mode, 'api_key': 8, 'version': version,
                            'correlation': correlation, 'forwarded': True,
                            'connection': conn_id,
                            'broker_response_hex': data.hex(),
                            'error_codes': commit_errors(data, version)})
                    close.set()
                    return
                if api_key == 8 and a.mode == 'hold-request':
                    record({'mode': a.mode, 'state': 'broker-response',
                            'api_key': 8, 'version': version,
                            'correlation': correlation, 'connection': conn_id,
                            'broker_response_hex': data.hex(),
                            'error_codes': commit_errors(data, version)})
                client_w.write(data)
                await client_w.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            close.set()
        except Exception as exc:
            record({'protocol_error': str(exc), 'direction': 'response'})
            close.set()

    tasks = [asyncio.create_task(requests()), asyncio.create_task(responses())]
    await close.wait()
    for task in tasks:
        task.cancel()
    broker_w.close()
    client_w.close()
    await asyncio.gather(broker_w.wait_closed(), client_w.wait_closed(), return_exceptions=True)

async def main():
    server = await asyncio.start_server(handle, '127.0.0.1', a.listen_port)
    if a.ready_file:
        a.ready_file.write_text('bound\n')
    async with server:
        await server.serve_forever()

asyncio.run(main())
