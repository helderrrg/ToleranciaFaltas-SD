#!/usr/bin/env python3

from concurrent.futures import ThreadPoolExecutor
import logging
from ms import receiveAll, reply, exitOnError, send

logging.getLogger().setLevel(logging.DEBUG)
executor=ThreadPoolExecutor(max_workers=1)

store = {}

def handle(msg):
    # State
    global node_id, node_ids

    # Message handlers
    if msg.body.type == 'init':
        node_id = msg.body.node_id
        node_ids = msg.body.node_ids
        logging.info('node %s initialized', node_id)

        reply(msg, type='init_ok')

    elif msg.body.type == 'read':
        if msg.body.key not in store:
            reply(msg, type='error', code=20, text='Key does not exist')
        else:
            key = msg.body.key
            value = store.get(key, None)
            logging.info(f'read {key} -> {value}')
            reply(msg, type='read_ok', value=value)

    elif msg.body.type == 'write':
        key = msg.body.key
        value = msg.body.value
        store[key] = value
        logging.info(f'write {key} = {value}')
        for dest in node_ids:
            if dest != node_id:
                send(node_id,dest, type='align_store', key=msg.body.key, value=msg.body.value)
                logging.info(f'sent align_store for key {msg.body.key} to node {dest}')
        reply(msg, type='write_ok')

    elif msg.body.type == 'cas':
        logging.info('casing %s', msg.body.key)
        if msg.body.key not in store:
            reply(msg, type='error', code=20, text='Key does not exist')
        elif store[msg.body.key] != getattr(msg.body, 'from'):
            reply(msg, type='error', code=22, text='CAS pre-condition failed')
        else:
            store[msg.body.key] = getattr(msg.body, 'to')
            for dest in node_ids:
                if dest != node_id:
                    send(node_id,dest, type='align_store', key=msg.body.key, value=msg.body.to)
                    logging.info(f'sent align_store for key {msg.body.key} to node {dest}')
            reply(msg, type='cas_ok')

    elif msg.body.type == 'align_store':
        key = msg.body.key
        value = msg.body.value
        store[key] = value
        logging.info(f'align store {key} = {value}')
        reply(msg, type='align_store_ok')


    else:
        logging.warning(f'unknown message type {msg.body.type}')
        
# Main loop
executor.map(lambda msg: exitOnError(handle, msg), receiveAll())
