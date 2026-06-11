# Distributed Chat Mesh – version i përmirësuar

Ky projekt demonstron 3 Chat Node në C# që komunikojnë me TCP në rrjet mesh, plus klient web real-time me WebSocket.

## Si me e nis

Në PowerShell:

```powershell
cd C:\Users\W11\OneDrive\Desktop\DistributedChatMesh\scripts
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\run-node-a.ps1
```

Hap edhe 2 terminala tjerë:

```powershell
.\run-node-b.ps1
.\run-node-c.ps1
```

Ose me i hap të gjitha menjëherë:

```powershell
.\start-all-nodes.ps1
```

Pastaj hape në browser:

- http://localhost:5001
- http://localhost:5002
- http://localhost:5003

## Çka plotëson

1. **3 Node mesh TCP**: A, B, C kanë TCP ports 6001/6002/6003 dhe logojnë topologjinë A<->B, A<->C, B<->C.
2. **Web client**: login, join room, chat real-time, listë userësh online, round-robin A→B→C.
3. **Flooding pa duplikime**: çdo mesazh ka ID dhe `Seen` map. Log-u tregon path p.sh. `A->B->C`.
4. **Consistent hashing**: 50 virtual nodes për Node, room→responsible node në panel.
5. **Failure Node B**: mbylle terminalin B, A/C logojnë DOWN dhe flooding e skip-on B.
6. **Anti-entropy**: çdo 10 sekonda dhe manual button; Node i rikthyer merr historikun e munguar.
7. **Rate limit**: max 20 messages/sec/user dhe max 100 WebSocket connections/node.
8. **Stress test**: button “Stress 15 userë / 5 dhoma”; logon threads dhe sequence.
9. **Network partition**: button “Network partition C / 20s”; C izolohet nga A/B, pastaj sync.
10. **Teori**: shih dokumentin Word në `docs`.

## Çka me tregu në video

1. Starto Node A/B/C.
2. Hape 4 tabs me user1/user2 në room1 dhe user3/user4 në room2.
3. Dërgo mesazh dhe trego log-un `flooding ... A->B->C`.
4. Kliko “5 dhoma + hashing”.
5. Mbylle Node B, dërgo mesazh, trego `peer B DOWN` dhe route-around.
6. Startoje B prapë dhe prit `anti-entropy sync completed`.
7. Kliko “Test rate-limit”.
8. Kliko “Stress 15 userë / 5 dhoma”.
9. Kliko “Network partition C / 20s” dhe pas 20 sekondave trego sync.
