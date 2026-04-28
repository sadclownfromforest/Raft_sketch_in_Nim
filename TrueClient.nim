import json_rpc/[rpcclient], chronos, json
import strutils
var
  client = newRpcSocketClient()
  i : int
proc getConnection() =
  while(true):
      echo i
      if waitFor client.connect("localhost", Port(8545 + i)).withTimeout(50.milliseconds):
        break
      i += 1
      i = i mod 3
getConnection()
while(true):
    var request = readLine(stdin)
    if request == "q":
        quit()
    else:
      var newRequest = request.strip().split(" ")
      if newRequest.len > 3:
        echo "Too much arguments"
      elif newRequest.len == 2:
        newRequest.add("None")
        echo "aaa"
      var json = %*{"Command":newRequest[0].toLowerAscii(),"firstArg":newRequest[1], "secondArg":newRequest[2]}
      var response = waitFor client.call("UserOperation", %[json])
      echo response
      if response == JsonString("Peer Was Disconnected"):
        waitFor client.close()
        getConnection()
        response = waitFor client.call("UserOperation", %[json])
        var item = parseJson(string(response))
        if item["status"].getStr() == "NotLeader":
          echo response
          waitFor client.connect("localhost", Port(item["LeaderPort"].getInt))
          response = waitFor client.call("UserOperation", %[json])
      else:
        var item = parseJson(string(response))
        if  item["status"].getStr() == "NotLeader":
          echo response
          waitFor client.connect("localhost", Port(item["LeaderPort"].getInt))
          response = waitFor client.call("UserOperation", %[json])
      echo response