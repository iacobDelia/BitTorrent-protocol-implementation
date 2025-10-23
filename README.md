# BitTorrent protocol implementation
Homework for my parallel and distributed algorithms class. BitTorrent protocol implementation using c++ and MPI.

## Peer implementation
### Initialization
Once the peer process starts, it first reads the files it owns and the files it wants. As for data structures, ``vector`` is used to store the names of the wanted files and ``unordered_map<string, file>`` is used for the owned files. The structure ``file`` contains the number of hashes and an ``unordered_map<int, string>`` is used for storing the index of the hash and the hash itself:
```cpp
struct file{
    int numHashes;
    unordered_map<int, string> hashes;
};
```
The peer then wants to send this information to the tracker. To do so, it adds all of it to a ``string`` variable that it is then converted to ``char`` and sent to the tracker. The peer then waits for the confirmation from the tracker that it has received the information about the other clients too and it starts the upload and download threads.
### Download thread
The client goes through the list of wanted files and starts to make requests to the tracker. It first asks for a list of the clients that have the file then it asks for the hashes. It makes requests for all the hashes it doesn't have one by one, sending a converted ``string`` that contains the name of the file, the index of the hash and the hash itself. If the message received back is ``ACK`` that singifies the segment of the file it wants has been sent and it can be marked as received. If the current segment reaches the number of hashes the file has but the number of hashes it owns isn't complete then the client starts the loop again.

In order to increase efficiency, the seeder that is sent a request changes every iteration. For example, if a file has 3 seeders, hash1 is sent to seeder1, hash2 to seeder2, hash3 to seeder3, hash4 to seeder1, hash5 to seeder2, etc. Every 10 hashes a request is made to the tracker to ensure the list of seeders of that file is updated.

Once a file has been successfully downloaded the client notifies the tracker. Next, a new file can begin downloading or, if all the files are done then the tracker is notified about this fact and the thread can exit.

### Upload thread
The upload thread listens continuously for requests. Once it receives one, if the sender is a fellow client, it parses its request and checks if the hash for the file it requested it's the same as the own it owns. If it is, it sends back a message containing ``ACK``, or ``NACK`` in the opposite scenario. If the sender of the message is the tracker and the message is that everyone has finished downloading, then the thread can exit.
## Tracker implementation
### Initalization
The tracker waits for all the clients to send the information about which files they own and which files they want to download. Once it receives the information from one of them, it parses the received string using ``stringstream``. ``unordered_map<string, file>`` is used to store the hashes and ``unordered_map<string, vector<int>>`` is used to remember the list of seeders for each file. It isn't necessary to know which tracker is still downloading so it's enough to use an ``int`` to keep track of the number of clients still making requests.

Once the tracker has received the information about all clients, it notifies all of them that they can start downloading and the tracker can start listening to their requests.

### Message listening
The tracker acts differently depending on what kind of message it receives:
- seed list requests: The tracker composes a message containing the list of all seeders for a file and the list of hashes of said file, then sends them both to the original sender;
- seed list refresh requests: Similar to the previous one, but the hash list isn't sent again;
- finished downloading a file notification: The tracker is notified that a client has finished downloading a file and adds it to the seeders corresponding to that file;
- finished downloading all files notification: The number of peers that are currently downloading is decreased, and once it reaches 0 a message is sent to all the clients to stop the uploading thread
