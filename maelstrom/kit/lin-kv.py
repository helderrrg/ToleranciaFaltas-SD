#!/usr/bin/env python3

# 'echo' workload in Python for Maelstrom
# with an addtional custom MyMsg message

import logging
from concurrent.futures import ThreadPoolExecutor
from ms import send, receiveAll, reply, exitOnError,get_msg_id

logging.getLogger().setLevel(logging.DEBUG)
executor=ThreadPoolExecutor(max_workers=1)

READ_QUORUM_SIZE = 3
WRITE_QUORUM_SIZE = 3

kv = {}

write_queue = []
timestamp_req_id = -1
timestamp_req_buffer = []
quorum_update_id = -1
quorum_update_buffer = []

read_queue = []
read_req_id = -1
read_req_buffer = []

def handle_write(msg):
    global timestamp_req_id
    logging.info('write request for key %s', msg.body.key)
    key = msg.body.key
    timestamp_req_id = get_msg_id()
    for node in node_ids:
        if node != node_id:
            send(node_id,node, type='quorum_timestamp_req', key=key)
    

def handle_read(msg):
    global read_req_id
    logging.info('read request for key %s', msg.body.key)
    key = msg.body.key
    read_req_id = get_msg_id()
    for node in node_ids:
        if node != node_id:
            send(node_id,node, type='quorum_read_req', key=key)
    

def handle(msg):
    # State
    global node_id, node_ids
    global kv
    global write_queue,timestamp_req_buffer,quorum_update_buffer, timestamp_req_id, quorum_update_id
    global read_queue,read_req_buffer,read_req_id
    
    # Message handlers
    if msg.body.type == 'init':
        node_id = msg.body.node_id
        node_ids = msg.body.node_ids
        logging.info('node %s initialized', node_id)

        reply(msg, type='init_ok')
    elif msg.body.type == 'read':
        if read_queue:
            read_queue.append(msg)
        else:
            read_queue.append(msg)
            handle_read(msg)
        
    elif msg.body.type == 'write':
        if write_queue:
            write_queue.append(msg)
        else:
            write_queue.append(msg)
            handle_write(msg)
    
        #reply(msg, type='write_ok')
        
    elif msg.body.type == 'quorum_timestamp_req':
        key = msg.body.key
        if key not in kv:
            reply(msg, type='quorum_timestamp_reply', key=key, value=None)
        else:
            reply(msg, type='quorum_timestamp_reply', key=key, value=kv[key])

    elif msg.body.type == 'quorum_timestamp_reply':
        request = write_queue[0]
        key = request.body.key
        if msg.body.in_reply_to <= timestamp_req_id or timestamp_req_id == -1:
            return
        timestamp_req_buffer.append(msg)
        if len(timestamp_req_buffer) >= WRITE_QUORUM_SIZE:
            value = write_queue[0].body.value
            #Remove not found keys
            timestamp_req_buffer = [msg for msg in timestamp_req_buffer if msg.body.value != None]
            if timestamp_req_buffer:
                timestamp_req_buffer.sort(key=lambda x: x.body.value[1], reverse=True)
                timestamp = timestamp_req_buffer[0].body.value[1] + 1
            else:
                timestamp = 1
            kv[key] = (value, timestamp,node_id)
            quorum_update_id = get_msg_id()
            for node in node_ids:
                if node != node_id:
                    send(node_id,node, type='write_quorum_update', key=key, value=kv[key])
            timestamp_req_id = -1
            
            
    elif msg.body.type == 'write_quorum_update':
        key = msg.body.key
        value = msg.body.value
        if key not in kv:
            kv[key] = value
        else:
            if kv[key][1] < value[1]:
                kv[key] = value
        reply(msg, type='write_quorum_update_ok')
        
    elif msg.body.type == 'write_quorum_update_ok':
        if msg.body.in_reply_to <= quorum_update_id or quorum_update_id == -1:
            return
        quorum_update_buffer.append(msg)
        if len(quorum_update_buffer) >= WRITE_QUORUM_SIZE:
            timestamp_req_buffer = []
            quorum_update_buffer = []
            request = write_queue.pop(0)
            reply(request, type='write_ok')
            quorum_update_id = -1
            if write_queue:
                handle(write_queue[0])

    elif msg.body.type == 'quorum_read_req':
        key = msg.body.key
        if key not in kv:
            reply(msg, type='quorum_read_reply', key=key, value=None)
        else:
            reply(msg, type='quorum_read_reply', key=key, value=kv[key])
    elif msg.body.type == 'quorum_read_reply':
        if msg.body.in_reply_to <= read_req_id or read_req_id == -1:
            logging.info('wrong reply id' + str(msg.body.in_reply_to) + ' ' + str(read_req_id))
            return
        read_req_buffer.append(msg)
        if len(read_req_buffer) >= READ_QUORUM_SIZE:
            #Remove None values
            read_req_buffer = [msg for msg in read_req_buffer if msg.body.value != None]
            if read_req_buffer:
                #Sort by timestamp
                read_req_buffer.sort(key=lambda x: (x.body.value[1],x.body.value[2]), reverse=True)
                value = read_req_buffer[0].body.value[0]
            else:
                value = None
            request = read_queue.pop(0)
            if value:
                reply(request, type='read_ok', value=value)
            else:
                reply(request, type='error', code=20)
            read_req_buffer = []
            read_req_id = -1
            if read_queue:
                handle(read_queue[0])
            
    #UNSUPPORTED
    elif msg.body.type == 'cas':
        reply(msg, type='error',code=10,info='unsupported')
    #    key = msg.body.key
    #    from_value = getattr(msg.body, 'from')
    #    to = msg.body.to
    #    logging.info('cas request for key %s from %s to %s', key, from_value, to)
    #    if key not in kv:
    #       reply(msg, type='error', code=20, key=msg.body.key)
    #        return
    #    if kv[key] != from_value:
    #        reply(msg, type='error', code=22, key=msg.body.key)
    #        return
    #    kv[key] = to
    #    reply(msg, type='cas_ok')
    else:
        logging.warning('unknown message type %s', msg.body.type)

# Main loop
executor.map(lambda msg: exitOnError(handle, msg), receiveAll())

# schedule deferred work with:
# executor.submit(exitOnError, myTask, args...)

# schedule a timeout with:
# from threading import Timer
# Timer(seconds, lambda: executor.submit(exitOnError, myTimeout, args...)).start()

# exitOnError is always optional, but useful for debugging