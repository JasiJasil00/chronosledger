#!/usr/bin/env python3
"""
Empty the bronze-events queue AND its dead-letter queue (demo reset only).

Uses your `az login` identity (DefaultAzureCredential -> AzureCliCredential) and its
Azure Service Bus Data Receiver role. No connection string, no SAS key.

Usage:  python scripts/purge_queue.py [--namespace sb-chronos-emadm] [--queue bronze-events]
"""
from __future__ import annotations

import argparse

from azure.identity import DefaultAzureCredential
from azure.servicebus import ServiceBusClient, ServiceBusReceiveMode, ServiceBusSubQueue, TransportType


def drain(client: ServiceBusClient, queue: str, sub_queue) -> int:
    removed = 0
    with client.get_queue_receiver(queue, sub_queue=sub_queue,
                                   receive_mode=ServiceBusReceiveMode.RECEIVE_AND_DELETE) as receiver:
        while True:
            batch = receiver.receive_messages(max_message_count=50, max_wait_time=5)
            if not batch:
                return removed
            removed += len(batch)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--namespace", default="sb-chronos-emadm")
    ap.add_argument("--queue", default="bronze-events")
    args = ap.parse_args()

    fqdn = f"{args.namespace}.servicebus.windows.net"
    # AMQP over WebSockets = port 443; plain AMQP (5671) is often blocked on campus/office networks
    with ServiceBusClient(fqdn, credential=DefaultAzureCredential(),
                          transport_type=TransportType.AmqpOverWebsocket) as client:
        active = drain(client, args.queue, None)
        dead = drain(client, args.queue, ServiceBusSubQueue.DEAD_LETTER)
    print(f"  queue {args.queue}: removed {active} active and {dead} dead-lettered message(s)")


if __name__ == "__main__":
    main()
