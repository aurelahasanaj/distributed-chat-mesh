# Distributed Chat Mesh

Distributed Chat Mesh është një aplikacion demonstrues në C#/.NET që simulon komunikim real-time ndërmjet disa nyjeve në një rrjet mesh. Projekti përdor TCP për komunikimin ndërmjet node-ve dhe WebSocket për komunikimin me klientin web.

## Përshkrimi i projektit

Projekti përmban 3 chat node: **Node A**, **Node B** dhe **Node C**. Secili node mund të pranojë klientë web, të dërgojë mesazhe në rrjet dhe të sinkronizohet me node-t e tjera.

Qëllimi i projektit është të demonstrojë koncepte të sistemeve të shpërndara si:

* komunikimi TCP ndërmjet node-ve;
* komunikimi real-time me WebSocket;
* mesh topology;
* flooding i mesazheve pa duplikime;
* consistent hashing për ndarjen e dhomave;
* detektimi i dështimit të node-ve;
* anti-entropy synchronization;
* network partition dhe rikthim pas sinkronizimit;
* rate limiting dhe stress testing.

## Teknologjitë e përdorura

* C#
* .NET
* TCP sockets
* WebSocket
* HTML, CSS dhe JavaScript
* PowerShell scripts

## Struktura e projektit

```text
DistributedChatMesh
├── ChatNode
│   ├── Program.cs
│   ├── ChatNode.csproj
│   └── wwwroot
│       └── index.html
├── scripts
│   ├── run-node-a.ps1
│   ├── run-node-b.ps1
│   ├── run-node-c.ps1
│   └── start-all-nodes.ps1
├── DistributedChatMesh.sln
├── README.md
└── .gitignore
```

## Si të ekzekutohet projekti

Hape PowerShell dhe kalo te folderi `scripts`:

```powershell
cd C:\Users\W11\OneDrive\Desktop\DistributedChatMesh\scripts
```

Lejo ekzekutimin e skriptave vetëm për sesionin aktual:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Për ta nisur Node A:

```powershell
.\run-node-a.ps1
```

Hap edhe dy terminale të tjera dhe nise Node B dhe Node C:

```powershell
.\run-node-b.ps1
```

```powershell
.\run-node-c.ps1
```

Ose mund t’i nisësh të gjitha node-t menjëherë me:

```powershell
.\start-all-nodes.ps1
```

Pastaj hape aplikacionin në browser:

```text
http://localhost:5001
http://localhost:5002
http://localhost:5003
```

## Funksionalitetet kryesore

### 1. Mesh TCP Network

Aplikacioni krijon 3 node që komunikojnë nëpërmjet TCP ports:

```text
Node A → 6001
Node B → 6002
Node C → 6003
```

Topologjia e rrjetit është mesh:

```text
A <-> B
A <-> C
B <-> C
```

### 2. Web Client Real-Time

Klienti web mundëson:

* login të përdoruesit;
* zgjedhjen e dhomës;
* dërgim dhe pranim të mesazheve në kohë reale;
* listë të përdoruesve online;
* shpërndarje të kërkesave me round-robin ndërmjet A, B dhe C.

### 3. Flooding pa duplikime

Çdo mesazh ka një ID unike. Node-t mbajnë një `Seen` map për të shmangur përsëritjen e mesazheve.

Në log mund të shihet rruga e mesazhit, për shembull:

```text
A -> B -> C
```

### 4. Consistent Hashing

Projekti përdor consistent hashing me 50 virtual nodes për çdo node. Çdo room caktohet te një responsible node.

Paneli i aplikacionit tregon se cili node është përgjegjës për secilën room.

### 5. Failure Handling

Nëse Node B mbyllet, Node A dhe Node C e detektojnë si të padisponueshëm dhe e shmangin gjatë komunikimit.

Në log shfaqet:

```text
peer B DOWN
```

Pas rikthimit të Node B, sistemi vazhdon sinkronizimin.

### 6. Anti-Entropy Synchronization

Sinkronizimi anti-entropy ndodh automatikisht çdo 10 sekonda. Ekziston edhe buton manual për ta aktivizuar sinkronizimin.

Kur një node rikthehet pas dështimit, ai merr mesazhet që i kanë munguar.

### 7. Rate Limiting

Sistemi kufizon:

```text
20 messages/sec/user
100 WebSocket connections/node
```

Kjo ndihmon në mbrojtjen e sistemit nga ngarkesa e tepërt.

### 8. Stress Test

Projekti përmban test simulues:

```text
Stress 15 users / 5 rooms
```

Ky test krijon ngarkesë artificiale dhe shfaq në log mënyrën se si sistemi i përballon mesazhet dhe lidhjet e shumta.

### 9. Network Partition

Butoni:

```text
Network partition C / 20s
```

izolon përkohësisht Node C nga Node A dhe Node B. Pas 20 sekondave, lidhja rikthehet dhe sistemi kryen sinkronizim.

## Çka mund të demonstrohet

Për demonstrim të projektit mund të ndiqen këta hapa:

1. Starto Node A, Node B dhe Node C.
2. Hape aplikacionin në disa browser tabs.
3. Kyçu me disa përdorues të ndryshëm.
4. Hyr në dhoma të ndryshme chat-i.
5. Dërgo mesazhe dhe trego flooding path në log.
6. Testo consistent hashing me disa dhoma.
7. Mbylle Node B dhe trego failure detection.
8. Startoje Node B përsëri dhe trego anti-entropy sync.
9. Testo rate limit.
10. Ekzekuto stress test.
11. Simulo network partition për Node C dhe trego sinkronizimin pas rikthimit.

## Përmbledhje

Ky projekt demonstron në mënyrë praktike disa koncepte të rëndësishme të sistemeve të shpërndara. Ai kombinon komunikimin TCP ndërmjet node-ve me komunikim WebSocket për klientët web, duke ofruar një shembull funksional të një sistemi chat të shpërndarë në rrjet mesh.
