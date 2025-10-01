from flask import Flask, request, jsonify
from time import sleep
import os, requests, logging
from apscheduler.schedulers.background import BackgroundScheduler
import hashlib

app = Flask(__name__)

kvs = {} # {key: val, ver, commit, origin, {deps}}
view = []
NODEID = int(os.getenv('NODE_IDENTIFIER', '0'))
localShard = None # our local shard

def mergeToServer(metadata):
    for key, (meta_origin, meta_version) in metadata.items():
        if getClosestClockwise(key) == localShard:
            if key not in kvs:
                kvs[key] = (None, meta_version, None, meta_origin, None)
            else:
                current_value, local_version, local_commit, local_origin, deps = kvs[key]
                if current_value is None and local_version < meta_version:
                    kvs[key] = (None, meta_version, None, meta_origin, deps)
    return

def waitForCommit(key, required_version, node_id=None):
    if required_version == 0:
        return
    if key not in kvs:
        app.logger.info(f"here1")
        if required_version == 0:
            app.logger.info(f"here2")
            return
        lookup_metadata = {"causal-metadata": {key: (None, required_version)}}
        remote_response = send_get_shard(key, lookup_metadata)
        if remote_response is not None and remote_response.get("value") is not None:
            app.logger.info(f"here3")
            remote_meta = remote_response.get("causal-metadata", {}).get(key, (None, 0))
            return
        while key not in kvs:
            app.logger.info(f"here4")
            sleep(0.1)
    while (kvs[key][2] is None or kvs[key][1] < required_version):
        app.logger.info(f"here5 reqver {required_version}")
        sleep(0.1)
    while (kvs[key][1] == required_version and (node_id != None and kvs[key][3] > node_id)):
        app.logger.info(f"here6")
        sleep(0.1)



def waitForDependencies(deps):
    if deps is None:
        return
    
    for dep_key, req_version in deps.items():
        if dep_key in kvs:
            if kvs[dep_key][0] is None:
                return

            waitForCommit(dep_key, req_version)

@app.route("/ping", methods=["GET"])
def ping():
    return '', 200

@app.route("/data", methods=["GET"])
def getData():
    if not view:
        return '', 503
    if not request.is_json or "causal-metadata" not in request.json:
        return '', 400
    metadata = request.json["causal-metadata"]
    for key, meta in metadata.items():
        required_version = meta[1]
        client_node = meta[0]
        waitForCommit(key, required_version, client_node)
    for key in kvs:
        while kvs[key][2] is None and key in metadata:
            sleep(0.1)
    for key in kvs:
        if key not in metadata or metadata[key][1] < kvs[key][1]:
            metadata[key] = (kvs[key][3], kvs[key][1])
    items = { key: kvs[key][0] for key in kvs if kvs[key][0] is not None }
    return jsonify({"items": items, "causal-metadata": metadata}), 200

def send_get_shard(key, data):

    correct_shard = getClosestClockwise(key)
    online_node = None
    for pair in view[correct_shard]:
        url = pair["address"]
        up_node =  requests.get(f"http://{url}/ping")
        if up_node.status_code == 200:
            online_node = url
            break
    
    if online_node == None:
        return None
    
    else:
        response = requests.get(f"http://{online_node}/data/{key}", json=data)

    return response.json()

def send_put_shard(key, data):
    correct_shard = getClosestClockwise(key)
    online_node = None
    for pair in view[correct_shard]:
        url = pair["address"]
        up_node =  requests.get(f"http://{url}/ping")
        if up_node.status_code == 200:
            online_node = url
            break
    
    if online_node == None: # No node in the key's correct shard is online.
        return online_node
    
    else: 
        response = requests.put(f"http://{online_node}/data/{key}", json=data)

    return response

@app.route("/data/<key>", methods=["PUT"])
def handleKey(key): # Hash the key, then forward to correct shard if needed
    if not view:
        return '', 503
    if not key:
        return '', 400
    if not request.is_json or "value" not in request.json or "causal-metadata" not in request.json:
        return '', 400
    
    if getClosestClockwise(key) != localShard:
        response = send_put_shard(key, request.json)
        if response == None:
            return request.json, 401
        return jsonify(response.json()), 200
    
    new_value = request.json["value"]
    causal_metadata = request.json["causal-metadata"]
    if key not in causal_metadata:
        version = 1
        causal_metadata[key] = (NODEID, version)
    else:
        version = causal_metadata[key][1] + 1
        causal_metadata[key] = (NODEID, version)
    
    app.logger.info(f"{causal_metadata}")
    deps = { k: v[1] for k, v in causal_metadata.items() if k != key }
    
    if key not in kvs:
        kvs[key] = (new_value, version, version, NODEID, deps)
        mergeToServer(causal_metadata)
        putBroadcast(key)
        return jsonify({"causal-metadata": causal_metadata}), 200
    if version > kvs[key][1]:
        kvs[key] = (new_value, version, version, NODEID, deps)
        mergeToServer(causal_metadata)
        putBroadcast(key)
    elif version < kvs[key][1]:
        pass
    elif version == kvs[key][1]:
        if NODEID > kvs[key][3]:
            kvs[key] = (new_value, version, version, NODEID, deps)
            mergeToServer(causal_metadata)
            putBroadcast(key)
    return jsonify({"causal-metadata": causal_metadata}), 200

@ app.route("/data/<key>", methods=["GET"])
def handleKeyGet(key):
    if not view:
        return '', 503
    if not key:
        return '', 400
    if not request.is_json or "causal-metadata" not in request.json:
        return '', 400
    
    # Forward to correct shard if key is not local
    if getClosestClockwise(key) != localShard:
        response = send_get_shard(key, request.json)
        if response == None:
            return request.json, 401
        return jsonify({"value": response["value"], "causal-metadata": response["causal-metadata"]})
    
    app.logger.info(f"key belongs in {getClosestClockwise(key)}, current is {localShard}")
    app.logger.info(f"kvs is {kvs}")
    causal_metadata = request.json["causal-metadata"]
    if key not in causal_metadata and (key not in kvs or kvs[key][0] is None):
        return jsonify({"causal-metadata": causal_metadata}), 404
    
    required_version = causal_metadata.get(key, (None, 0))[1]
    client_node = causal_metadata.get(key, (None, None))[0]
    
    # Wait until the requested key is committed
    app.logger.info(f"reading {key}, kvs cur {kvs}, RV {required_version}")
    waitForCommit(key, required_version, node_id=client_node)
    if key not in kvs:
        return jsonify({"causal-metadata": causal_metadata}), 404
    
    value, version, commit, origin, deps = kvs[key]

    if deps:
        for dep_key, dep_version in deps.items():
            if dep_key in kvs:
                if dep_key in causal_metadata and causal_metadata[dep_key][1] < dep_version:
                    waitForCommit(dep_key, dep_version)
            #elif deps:
                #send_get_shard(dep_key, {"causal-metadata": {dep_key: (None, dep_version)}})
    
    # update metadata 
    if key not in causal_metadata or causal_metadata[key][1] < version:
        causal_metadata[key] = (origin, version)
        if deps:
            for dep in deps:
                if dep in kvs:
                    _, dep_version, _, dep_origin, _ = kvs[dep]
                    causal_metadata[dep] = (dep_origin, deps[dep])
    
    return jsonify({"value": value, "causal-metadata": causal_metadata}), 200


@app.route("/view", methods=["PUT"])
def updateView(): # Process view into shards and their nodes
    global view

    if not request.is_json or "view" not in request.json:
        return '', 400
    view = request.json["view"]

    #print(view, flush = True)

    global localShard
    localShard = None
    for shard, nodes in view.items():
        for node in nodes:
            if node["id"] == NODEID:
                localShard = shard
                break
        if localShard: # Skip if we have localShard defined
            break
    
    toRemove = []
    if not localShard: # Disperse if you have no shard
        for key, value in kvs.items(): # Distribute your keys
            rightfulShard = getClosestClockwise(key)
            print(f"Key: {key}, Rightful Shard: {rightfulShard}, Local Shard: {localShard}", flush=True)
            if rightfulShard != localShard:
                toRemove.append(key)
            for node in view[rightfulShard]:
                url = f"http://{node['address']}/data/{key}"
                try:
                    requests.put(url, json={"value": value, "causal-metadata" : {}}, timeout=0.1) # DONT FORGET TO ADD CAUSAL METADATA
                except:
                    pass
        for item in toRemove: # Clean up KVS
            kvs.pop(item, None)
        return '', 200
    
    # Distribute
    clockwiseNeighbor = getClosestClockwise(localShard)
    print(f"Local Shard | Hash: {localShard} | {get_hash(localShard)}, Clockwise neighbor | Hash: {clockwiseNeighbor} | {get_hash(clockwiseNeighbor)}", flush=True)
    if clockwiseNeighbor != localShard: # If the shard is not the only one
        tempkvs = kvs.copy() #Just in case we get a put in the middle of distribution
        for key, value in tempkvs.items(): # Distribute your keys
            rightfulShard = getClosestClockwise(key)
            print(f"Key: {key}, Rightful Shard: {rightfulShard}, Local Shard: {localShard}", flush=True)
            if rightfulShard != localShard:
                toRemove.append(key)
            for node in view[rightfulShard]:
                url = f"http://{node['address']}/data/{key}"
                try:
                    requests.put(url, json={"value": value, "causal-metadata" : {}}, timeout=0.1) # DONT FORGET TO ADD CAUSAL METADATA
                except:
                    pass
    
    for item in toRemove: # Clean up KVS
        kvs.pop(item, None)
    

    # Ask for data from neighbor
    neighborData = None 
    if clockwiseNeighbor != localShard:
        for node in view[clockwiseNeighbor]:
            askAddress = node["address"]
            url = f"http://{askAddress}/hydrateRequest"
            try:
                neighborResponse = requests.get(url, json={"id": NODEID}, timeout=0.1)
                neighborData = neighborResponse.json()
                break
            except: 
                pass
        
        toRemoveNeighbor = [] # Double check you're supposed to receive this
        if neighborData != None:
            for key, value in neighborData.items():
                clockwiseShard = getClosestClockwise(key)
                if localShard != clockwiseShard:
                    toRemoveNeighbor.append(key)
            for item in toRemoveNeighbor: # Clean up KVS
                neighborData.pop(item, None)

    # Combine the Data
    if neighborData: kvs.update(neighborData) # NOT SURE IF THIS IS THE BEST WAY TO BE CAUSALLY CONSISTENT
    gossip()
    app.logger.info(f"{NODEID} KVS: {kvs}")
    return '', 200

@app.route("/gossip", methods=["PUT"])
def processGossip():
    if not request.is_json or "value" not in request.json:
        return '', 400
    outerKVS = request.json["value"]
    for key, tup in outerKVS.items():
        if key not in kvs:
            kvs[key] = tup
            specificBroadcast(key)
        else:
            local_value, local_version, local_commit, local_origin, local_deps = kvs[key]
            ext_value, ext_version, ext_commit, ext_origin, ext_deps = tup
            if ext_version > local_version:
                kvs[key] = tup
                specificBroadcast(key)
            elif ext_version == local_version:
                if (local_commit is None and ext_commit is not None) or (ext_origin < local_origin):
                    kvs[key] = tup
                    specificBroadcast(key)
    app.logger.info(f"KVS after gossip is {kvs}")
    return '', 200

@app.route("/gossip/<key>", methods=["PUT"])
def targetedGossip(key):
    if not key:
        return '', 400
    data = request.json
    ext_value = data["value"]
    ext_version = data["version"]
    ext_commit = data.get("commit")
    if ext_commit is None:
        ext_commit = ext_version
    ext_origin = data.get("origin", NODEID)
    ext_deps = data.get("deps")
    if key not in kvs:
        kvs[key] = (ext_value, ext_version, ext_commit, ext_origin, ext_deps)
    else:
        local_value, local_version, local_commit, local_origin, local_deps = kvs[key]
        if ext_version > local_version:
            kvs[key] = (ext_value, ext_version, ext_commit, ext_origin, ext_deps)
        elif ext_version == local_version:
            if (local_commit is None and ext_commit is not None) or (ext_origin < local_origin):
                kvs[key] = (ext_value, ext_version, ext_commit, ext_origin, ext_deps)
    return '', 200

@app.route("/hydrateRequest", methods=["GET"])
def hydrateRespond():
    if not request.is_json or "id" not in request.json:
        return '', 400
    data = request.json
    toHydrateID = data["id"]

    targetAddress = None # Find the target shard
    targetShard = None
    #print(view, flush=True)
    for shard in view:
        #print("Shard:" + shard, flush=True)
        for node in view[shard]:
            #print("Node:" + str(node), flush=True)
            if node["id"] == toHydrateID:
                targetAddress = node["address"]
                targetShard = shard
                break
        if targetAddress: # Skip if we have targetShard defined
            break
    
    # if not targetAddress: # If we don't know who you are, ignore
    #     return '', 400

    returnDict = {} 
    toRemove = []
    for key, value in kvs.items(): # Hydrate person according to hash map
        clockwiseShard = getClosestClockwise(key)
        #print(f"Key: {key}, Hash: {get_hash(key)}, Clockwise to Key: {clockwiseShard}, Local Shard: {localShard}", flush=True)
        if targetShard == clockwiseShard:
            returnDict[key] = value
            if targetShard != localShard:
                toRemove.append(key)
    
    # for item in toRemove: # Clean up KVS
    #     kvs.pop(item, None)

    #print("Hydrating with " + str(returnDict), flush=True)
    app.logger.info(f"Hydrate, is {kvs}")
    return jsonify(returnDict), 200
    

def specificBroadcast(key):
    for node in view[localShard]:
        if node["id"] != NODEID:
            url = f"http://{node['address']}/gossip/"
            try:
                requests.put(url, json={
                    "value": kvs[key][0],
                    "version": kvs[key][1],
                    "commit": kvs[key][2],
                    "origin": kvs[key][3],
                    "deps": kvs[key][4]
                }, timeout=0.1)
            except Exception:
                continue
    return

def gossip():
    if not localShard:
        return
    for node in view[localShard]: # Only send data to nodes in shard
        if node["id"] != NODEID:
            url = f"http://{node['address']}/gossip"
            try:
                requests.put(url, json={"value": kvs}, timeout=0.1)
            except Exception:
                continue
    return

def putBroadcast(key):
    specificBroadcast(key)

def get_hash(value):
    return int(hashlib.sha256(value.encode('utf-8')).hexdigest(), 16)

def getClosestClockwise(key):
    keyHash = get_hash(key)  # Compute the hash of the key
    closest = None
    minDiff = float('inf')

    for shard in view:
        shardHash = get_hash(shard)  # Compute the hash of the shard

        diff = shardHash - keyHash
        if diff > 0 and diff < minDiff:
            minDiff = diff
            closest = shard

    return closest if closest is not None else list(view.keys())[0]  # Default to the first shard if none found


def getClosestCounterClock(key):
    keyHash = hash(key)
    closest = None
    largest = None
    maxDiff = float('-inf')

    for shard in view:
        shardHash = hash(shard)

        if largest is None or shardHash > hash(largest):
            largest = shard

        diff = shardHash - keyHash
        if diff < 0 and diff > maxDiff:
            maxDiff = diff
            closest = shard

    return closest if closest is not None else largest

scheduler = BackgroundScheduler()
scheduler.add_job(gossip, 'interval', seconds=1, max_instances=100)
scheduler.start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8081, debug=True)