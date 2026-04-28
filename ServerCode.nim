import json_rpc/[rpcserver, rpcclient], chronos, json, std/os, threadpool, std/random, std/tables, std/options, locks, std/jsonutils, std/math


randomize()
var allPort = [8545,8546,8547]
var port : int
var otherServer : array[2, int]
const numberOfNode = 2
port = parseInt(paramStr(1))
var s = 0
for i in 0..len(allPort) - 1:
    if port != allPort[i]:
        otherServer[s] = allPort[i]
        s = s + 1
echo "OtherServers: ", otherServer
type
  Status = enum
    Success, Fail

type
  Role = enum
    Follower, Candidate, Leader

var serversAlive : array[numberOfNode,Status] 

var srv = newRpcSocketServer("localhost", Port(port))

var lock : Lock
initLock(lock)
var
    storage = initTable[string, int]()
    commitIndex = -1
    lastApplied = 0
    log : seq[tuple[entry: tuple[command: string, firstArg: string, secondArg: string], term: int]]
    entris : array[numberOfNode, seq[tuple[entry: tuple[command: string, firstArg: string, secondArg: string], term: int]]]
    nextIndex : array[numberOfNode, int]
    matchIndex : array[numberOfNode, int]
    id = abs(8545 - port)
    role: Role = Follower
    currentTerm = 0
    votedFor: int = -1
    gotMessage = 0
    currentLeader = -1
    prevLogTerm : array[numberOfNode, int]
    prevLogIndex : array[numberOfNode, int]
nextIndex = [0, 0]
matchIndex = [0, 0]


proc sendRequest(i: int, clients:  array[0..1, RpcSocketClient],request: string): Future[types.JsonString] {.async} =
    echo "request Send" & $i & " " & $serversAlive[i]
    if serversAlive[i] == Success:
        try:
            var response: Future[types.JsonString]
            var json : JsonNode
            var mylastLogIndex: int
            var mylastLogterm: int
            var myCurrentTerm : int
            # var prevLogTerm : int
            # var prevLogIndex : int
            var localEntris : array[numberOfNode, seq[tuple[entry: tuple[command: string, firstArg: string, secondArg: string], term: int]]]
            {.cast(gcsafe).}:
                withLock(lock):
                    mylastLogIndex = log.len

                    for j in 0..1:
                        if entris.len != 0:
                            for item in entris[j]:
                                localEntris[j].add(item)
                    if mylastLogIndex == 0:
                        prevLogTerm[i] = 0
                        mylastLogterm = 0
                        prevLogIndex[i] = 0
                    else:
                        # if log.len == 1:
                        #     if localEntris[i].len != 0:
                        #         echo "NextINdexOOHH" & $(nextIndex[i] - 1)
                        #         echo "prevLogTerm" & $log[nextIndex[i] - 1]
                        #         prevLogIndex = nextIndex[i] - 1
                        #         prevLogTerm = log[nextIndex[i] - 1].term
                        # else:
                        #     if localEntris[i].len != 0:
                        #         echo "NextINdex" & $(nextIndex[i] - 2)
                        #         echo "prevLogTerm" & $log[nextIndex[i] - 2]
                        #         prevLogIndex = nextIndex[i] - 2
                        #         prevLogTerm = log[nextIndex[i] - 2].term
                        mylastLogterm = log[log.len-1].term
                        # prevLogTerm = mylastLogterm
                        # prevLogIndex = log.len - 1
                    myCurrentTerm = currentTerm

            if request == "HeartBeat":
                json = %*{"CandidateTerm": myCurrentTerm , "LeaderId": id, "AppendEntries": jsonutils.toJson(localEntris[i]), "prevLogIndex" : prevLogIndex[i], "prevLogTerm" : prevLogTerm[i], "LeaderCommit": commitIndex }
            elif request == "RequestVote":
                json = %*{"CandidateTerm": myCurrentTerm , "CandidateId": id, "LastLogIndex": mylastLogIndex, "LastLogTerm": mylastLogterm}
            echo json
            response = clients[i].call(request, %[json])   
            echo "I am SSSSSS"    
            await sleepAsync(100.milliseconds) or response
            if response.finished:
                if response.read == JsonString("Peer Was Disconnected"):
                    {.cast(gcsafe).}:
                        withLock(lock):
                            matchIndex[i] = 0
                    echo "Connection FailedAAAAAAAA"
                    await clients[i].close
                    serversAlive[i] = Fail
                    return  JsonString("Dead")
                echo "Good time ", i

                # var response = await clients[i].call("HeartBeat", %[%1])
                return response.read
            else:
                echo "Connection Failedops"
                # await clients[i].close
                serversAlive[i] = Fail
                return  JsonString("Dead")
        except AssertionDefect:
            echo "AssertionDefect" &  getCurrentExceptionMsg()
            await clients[i].close
            serversAlive[i] = Fail
            return  JsonString("Dead")
        except TransportOsError:
            echo "TransportOsError"
            await clients[i].close
            serversAlive[i] = Fail
            return  JsonString("Dead")
        except TransportUseClosedError:
            echo "TransportUseClosedError"
            # await clients[i].close
            serversAlive[i] = Fail
            return  JsonString("Dead")
    else:
        try:
            var a: int
            if i == 0:
                a = otherServer[i]
            if i == 1:
                a = otherServer[i]
            if await clients[i].connect("localhost", Port(a)).withTimeout(100.milliseconds):
                serversAlive[i] = Success
                echo "------------------------------------------------------------------------" & $i
                return JsonString("Dead")
            else:
                echo "Connection Failedhaha"
                # await clients[i].close
                return  JsonString("Dead")
        except TransportUseClosedError, TransportOsError, AssertionDefect:
            echo "Connection Failed"
            await clients[i].close
            return  JsonString("Dead")
    
proc tryConnect(i: int, client: RpcSocketClient): Future[void] {.async} =
    var port: int
    if i == 0:
        port = otherServer[i]
    if i == 1:
        port = otherServer[i]

    if await client.connect("localhost", Port(port)).withTimeout(50.milliseconds):
        serversAlive[i] = Success
        echo "SUCCERSS", port
        return
    else:
        echo "Connection Failedhaha", port
        serversAlive[i] = Fail
        #    await client.close
        return  

proc spawnRequest(clients: var array[0..1, RpcSocketClient], request: string): array[2, types.JsonString]  = 
    echo "I am here"
    var  respones: array[2, Future[types.JsonString]]
    for i in 0..1:
        respones[i] = sendRequest(i,clients,request)
        if respones[i].finished:
            echo respones[i].read
    var trueResponse: array[2, types.JsonString]
    waitFor respones.allFutures
    # var a = waitFor simpleTimeout(respones)
    # var trueRespones: array[2, types.JsonString]

    # if a == Fail:
    for i in 0..1:
        trueResponse[i] = respones[i].read
    result = trueResponse


proc heartBeat() =
    # waitFor globalClient.connect("localhost", Port(8546))
    var clients: array[2,RpcSocketClient ]
    clients[0] = newRpcSocketClient()
    waitFor tryConnect(0, clients[0])
    clients[1] = newRpcSocketClient()
    waitFor tryConnect(1, clients[1])
    while(true):
        {.cast(gcsafe).}:
            withLock(lock):
                echo "Current log:", log
        sleep(1000)
        var boxningResponses = spawnRequest(clients, "HeartBeat")
        # for i in 0..1:
        #     responses[i] = boxningResponses[i].read()
        # var response =  waitFor globalClient.call("HeartBeat", %[%1])
                # echo "stop"
        for i ,item in boxningResponses:
            if item != JsonString("Dead"):
                echo item
                var jsoneNode = parseJson(string(item))
                echo jsoneNode["ServerId"].getStr & " alive"
                if jsoneNode["Success"].jsonTo(Status) == Success:
                    {.cast(gcsafe).}:
                        withLock(lock):
                            if entris[i].len != 0:
                                nextIndex[i] = log.len + 1
                                matchIndex[i] = log.len - 1 
                                entris[i] = @[]
                if jsoneNode["Success"].jsonTo(Status) == Fail:
                    {.cast(gcsafe).}:
                        withLock(lock):
                            nextIndex[i] -= 1
                            prevLogTerm[i] = log[nextIndex[i] - 1].term
                            prevLogIndex[i] = nextIndex[i] - 1
                            var append : seq[tuple[entry: tuple[command: string, firstArg: string, secondArg: string], term: int]]
                            append.add(log[nextIndex[i] - 1]) 
                            for item in entris[i]:
                                append.add(item)
                            entris[i] = append
                {.cast(gcsafe).}:
                    withLock(lock):
                        if log.len != 0:
                            echo "MatchIndex ", matchIndex
                            withLock(lock):
                                var min = matchIndex.min
                                for i in matchIndex:
                                    if i < 0:
                                        discard
                                    else:
                                        if i < min:
                                            min = i
                                if min > commitIndex:
                                    commitIndex = min        

        # echo "ssssss"
        # if parseInt($response) == 1:
        #     echo   "serveres alive"
        # i += 1
        # if i mod 2 != 0:
        #     waitFor globalClient.connect("localhost", Port(8547))
        # else:
        #     waitFor globalClient.connect("localhost", Port(8546))
proc electionProcedure() = 
    var clients: array[2,RpcSocketClient]
    var countOfVote = 1
    withLock(lock):
        votedFor = id
    clients[0] = newRpcSocketClient()
    waitFor tryConnect(0, clients[0])
    clients[1] = newRpcSocketClient()
    waitFor tryConnect(1, clients[1])
    var boxningResponses = spawnRequest(clients,"RequestVote")
    for item in boxningResponses:
        if item != JsonString("Dead"):
            echo item
            var jsoneNode = parseJson(string(item))
            echo jsoneNode["voteGranted"].kind
            echo jsoneNode["voteGranted"]
            if jsoneNode["voteGranted"].getInt == id:
                countOfVote += 1
    if countOfVote >= 2:
        withLock(lock):
            role = Leader
    else:
        votedFor = -1
        role= Follower
        sleep(rand(2000..5000))
    

proc main() =
    while true:
        {.cast(gcsafe).}:
            withLock(lock):
                echo log
        case role:
            of Follower:
                sleep(rand(2000..5000))
                if gotMessage == 0:
                    echo "Start ELECTION"
                    withLock(lock):
                        role = Candidate
                        currentTerm += 1
                else:
                    gotMessage = 0
            of Candidate:
                {.cast(gcsafe).}:
                    withLock(lock):
                        nextIndex = [log.len + 1, log.len + 1]
                electionProcedure()
            of Leader:
                echo "I AM LEADER"
                {.cast(gcsafe).}:
                    withLock(lock):
                        nextIndex = [log.len + 1, log.len + 1]
                heartBeat()


srv.rpc("UserOperation") do(input: JsonNode) -> JsonNode:
    var countOfAlive = 1
    for node in serversAlive:
            if  node == Success:
                countOfAlive += 1
    if countOfAlive < 2:
        return %*{"status": Status(Fail)}
    if role != Leader:
        return %*{"status": "NotLeader", "LeaderPort": int(8545 + currentLeader)}
    var entry : tuple[command: string, firstArg: string, secondArg: string]
    {.cast(gcsafe).}:
        withLock(lock):
            entry = (command: input["Command"].getStr(), firstArg :input["firstArg"].getStr(), secondArg: input["secondArg"].getStr())
            if log.len == 0:
                for i in 0..1: 
                    prevLogTerm[i] = 0
                    prevLogIndex[i] = 0
            else:
                for i in 0..1: 
                    prevLogTerm[i] = log[log.len-1].term
                    prevLogIndex[i] = log.len - 1
            log.add((entry, currentTerm))
            for i in 0..1:
                entris[i].add((entry, currentTerm))
             
    result = %*{"status": Status(Success)}
    if entry.command == "get":
        result =  %*{"status": Status(Success), "result": int(2)}


srv.rpc("HeartBeat") do(input1: JsonNode) -> JsonNode:
    var candidateTerm = input1["CandidateTerm"].getInt()
    var candidateId = input1["LeaderId"].getInt()
    var appendEntries = input1["AppendEntries"].jsonTo(seq[tuple[entry: tuple[command: string, firstArg: string, secondArg: string], term: int]])
    var getPrevLogIndex = input1["prevLogIndex"].getInt()
    var getPrevLogTerm = input1["prevLogTerm"].getInt()
    var getLeaderCommit = input1["LeaderCommit"].getInt()
    
    gotMessage = 1
    if votedFor != -1:
        votedFor = -1
    echo "Get Heartbeat"
    currentLeader = candidateId

    {.cast(gcsafe).}:
        withLock(lock):
            if  appendEntries.len != 0:
                echo "getPrevLogIndex " & $getPrevLogIndex
                if getPrevLogIndex > log.len:
                    return %*{"term":  currentTerm, "Success": Status(Fail), "ServerId": id}
                if log.len != 0:
                    if log[getPrevLogIndex].term != getPrevLogTerm:
                        return %*{"term":  currentTerm, "Success": Status(Fail), "ServerId": id}
            for item in appendEntries:
                log.add(item)
    var gripCurrentTerm: int
    withlock(lock):
        gripCurrentTerm = currentTerm

    if gripCurrentTerm <= candidateTerm:
        withLock(lock):
            currentTerm = candidateTerm
            if role != Follower:
                role = Follower

    result = %*{"term":  currentTerm, "Success": Status(Success), "ServerId": id}

srv.rpc("RequestVote") do(input: JsonNode) -> JsonNode:
    echo "GETVOTE"
    echo input
    var
        candidateTerm = input["CandidateTerm"].getInt()
        candidateId = input["CandidateId"].getInt()
        getlastLogIndex = input["LastLogIndex"].getInt()
        getlastLogterm = input["LastLogTerm"].getInt()
        mylastLogIndex: int
        mylastLogterm: int
        gripCurrentTerm: int
        gripvotedFor: int
    {.cast(gcsafe).}:
        withLock(lock):
            mylastLogIndex = log.len
            if mylastLogIndex == 0:
                mylastLogterm = 0
            else:
                mylastLogterm = log[log.len-1].term
            gripCurrentTerm = currentTerm
            gripvotedFor = votedFor
    if gripCurrentTerm < candidateTerm:
        gripCurrentTerm = candidateTerm 
        gotMessage = 1
        if getlastLogterm > mylastLogterm:
            if gripvotedFor == -1:
                if role != Follower:
                    role = Follower
                gotMessage = 1
                votedFor = candidateId
        elif getlastLogterm == mylastLogterm:
            if getlastLogIndex >= mylastLogIndex:
                if gripvotedFor == -1:
                    if role != Follower:
                        role = Follower
                    gotMessage = 1
                    votedFor = candidateId
    result = %*{"term":  currentTerm, "voteGranted": votedFor}

srv.start()
spawn main()
runForever()
