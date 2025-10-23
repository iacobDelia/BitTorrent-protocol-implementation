#include <mpi.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string>
#include <vector>
#include <unordered_map>
#include <fstream>
#include <sstream>
#include <string.h>
#include <algorithm>
#include <iostream>
#define TRACKER_RANK 0
#define MAX_FILES 10
#define MAX_FILENAME 15
#define HASH_SIZE 32
#define MAX_CHUNKS 100
#define TAG 0
#define GIVEMESWARM 1
#define REFRESHSWARM 20
#define ADDMETOSWARM 10
#define ACK 2
#define NACK 3
#define ENDALL 5
#define DONEALL 6
using namespace std;
int DOWN_TAG = 1, UP_TAG = 2, TRACKER_TAG = 3, DONE_TAG = 4, BUF_TAG = 5, HASH_TAG = 10, FINISH_ALL_TAG = 12;
struct file{
    file(){
        unordered_map<int, string> tempMap;
        this->hashes = tempMap;
        this->numHashes = 0;
    }
    file(int numHashes, unordered_map<int, string> hashes){
        this->hashes = hashes;
        this->numHashes = numHashes;
    }
    int numHashes;
    unordered_map<int, string> hashes;
};

struct threadArgs{
    int index;
    // where we remember the files we own
    unordered_map<string, file> *ownedFiles;
    // files we want
    vector<string> wantedFiles;

};

// ask the tracker to send us the clients that have the file we want
vector<int> sendSwarmReq(string wantedWord, int* size) {

    int file_size = wantedWord.size();
    MPI_Send(&file_size, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
    MPI_Send(wantedWord.c_str(), file_size, MPI_CHAR, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);

    // receive answer
    int newSize;
    MPI_Recv(&newSize, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    int newBuf[newSize];
    MPI_Recv(newBuf, newSize, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    *size = newSize;
    vector<int> newV(newBuf, newBuf + newSize * sizeof(int));
    return newV;
}

// ask the tracker to give us the hashes for the file we want
file receiveHashes(int rank){
    int size = 0;

    MPI_Recv(&size, 1, MPI_INT, TRACKER_RANK, HASH_TAG + rank, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
	char buf[size] = {0};
	MPI_Recv(buf, size, MPI_CHAR, TRACKER_RANK, HASH_TAG + rank, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    
    string list(buf);
    stringstream sStream(buf);
    string segment;
    unordered_map<int, string> hashes;

    // read the number of expected hashes
    getline(sStream, segment, '\n');
    int numHashes = stoi(segment);
    for(int j = 0; j < numHashes; j++){
        getline(sStream, segment, '\n');
        int index = stoi(segment);
        getline(sStream, segment, '\n');
        string crtHash = segment;
        hashes.insert({index, crtHash});
    }
    return file(numHashes, hashes);
}

// signal to the tracker that we're done downloading that file
void sendDoneMsg(string name){
    int msg = ADDMETOSWARM;
    // send request
    MPI_Send(&msg, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
    int file_size = name.size();
    MPI_Send(&file_size, 1, MPI_INT, TRACKER_RANK, DONE_TAG, MPI_COMM_WORLD);
    MPI_Send(name.c_str(), file_size, MPI_CHAR, TRACKER_RANK, DONE_TAG, MPI_COMM_WORLD);
}

// write the file to a folder
void writeFile(int rank, string name, file fileInfo){
    string fileOutName = "client" + to_string(rank);
    fileOutName += "_" + name;

    ofstream fout(fileOutName.c_str());
    for(int i = 0; i < fileInfo.numHashes; i++){
        fout<<fileInfo.hashes.at(i)<<"\n";
    }
    fout.close();
}
vector<bool> makeFalseVector(int size){
    vector<bool> myVect;
    for(int i = 0; i < size; i++){
        myVect.push_back(false);
    }
    return myVect;
}
void *download_thread_func(void *arg)
{
    file fileInfo;
    threadArgs *args = (threadArgs *)arg;
    // check if we have what to download, else exit
    if(args->wantedFiles.size() != 0)
    {
        for(auto it : args->wantedFiles){
            vector<int> sList;
            sList.clear();
            int swarmSize;
            int msg = GIVEMESWARM;
            // send request
            MPI_Send(&msg, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
            // receive swarm and hashes for the file
            sList = sendSwarmReq(it, &swarmSize);
            fileInfo = receiveHashes(args->index);

            //start receiving the file
            int numSegRec = 0, crtSeed = 0, crtSeg = 0, count10 = 0;
            vector<bool> ownedSegments = makeFalseVector(fileInfo.numHashes);
            while(numSegRec < fileInfo.numHashes) {
                if(ownedSegments[crtSeg] == false){
                    // form the request
                    string req;
                    req += it + "\n";
                    req += to_string(crtSeg) + "\n";
                    req += fileInfo.hashes.at(crtSeg) + "\n";
                    req += "\0";
                    int size = req.size();

                    MPI_Send(&size, 1, MPI_INT, sList[crtSeed], DOWN_TAG, MPI_COMM_WORLD);
                    MPI_Send(req.c_str(), size, MPI_CHAR, sList[crtSeed], BUF_TAG, MPI_COMM_WORLD);
                    // wait for response
                    
                    int resp;
                    MPI_Recv(&resp, 1, MPI_INT, sList[crtSeed], UP_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
                    
                    // mark the segment as found
                    if(resp == ACK){
                        numSegRec++;
                        ownedSegments[crtSeg] = true;
                    }
                }

                // do this to avoid bothering the same seed too many times
                crtSeed++;
                if(crtSeed == swarmSize){
                    crtSeed = 0;
                }
                crtSeg++;
                // if we didnt find all the segments then start again
                if(crtSeg == fileInfo.numHashes){
                    crtSeg = 0;
                }
                count10++;
                // send request to update the swarm list
                if(count10 == 10){
                    sList.clear();
                    int msg = REFRESHSWARM;
                    // send request
                    MPI_Send(&msg, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
                    sList = sendSwarmReq(it, &swarmSize);
                }
            }
            writeFile(args->index, it, fileInfo);
            // add to owned files
            args->ownedFiles->insert({it, fileInfo});
            // tell tracker to add this client to the swarm of this folder
            sendDoneMsg(it);
            fileInfo.hashes.clear();
        }
        // at the end notify everything is done
        int msg = DONEALL;
        // send request
        MPI_Send(&msg, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
    }
    pthread_exit(NULL);
}


void *upload_thread_func(void *arg)
{
    threadArgs *args = (threadArgs *)arg;

    bool isDone = false;
    while(!isDone){
        // receive the size, then the request itself
        int sizeResponse;
        MPI_Status status;
        
        MPI_Recv(&sizeResponse, 1, MPI_INT, MPI_ANY_SOURCE, DOWN_TAG, MPI_COMM_WORLD, &status);
        if(status.MPI_SOURCE == 0 && sizeResponse == ENDALL){
            isDone = true;
            break;
        }
        char buf[sizeResponse];
        int source = status.MPI_SOURCE;
        MPI_Recv(buf, sizeResponse, MPI_CHAR, source, BUF_TAG, MPI_COMM_WORLD, &status);
        // parse the received request
        string response(buf);
        string segment;
        stringstream myStream(response);

        getline(myStream, segment, '\n');
        string fileName = segment;
        getline(myStream, segment, '\n');

        int index = stoi(segment);
        getline(myStream, segment, '\n');
        string hash = segment;

        int resp = ACK;
        // check if the hash matches with what we have
        if(hash != args->ownedFiles->at(fileName).hashes.at(index)){
            resp = NACK;
        }
        //send response
        MPI_Send(&resp, 1, MPI_INT, source, UP_TAG, MPI_COMM_WORLD);
    }
    pthread_exit(NULL);
}

void parse_list(string buf, int source, unordered_map<string, vector<int>>* sList, unordered_map<string, file>* fList, int* npeers){
    string delimiter  = "\n";
    stringstream sStream(buf);
    string segment;
    // read the number of files to be read
    getline(sStream, segment, '\n');
    int nFiles = stoi(segment);

    for(int i = 0; i < nFiles; i++){
        // read the name
        getline(sStream, segment, '\n');
        string fileName = segment;
        // add to source list
        auto where = sList->find(fileName);
        if(where != sList->end()){
            vector<int> crtList = where->second;
            if(find(crtList.begin(), crtList.end(), source) == crtList.end()){
                crtList.push_back(source);
                where->second = crtList;
            }
        } else {
            vector<int> newList;
            newList.push_back(source);
            sList->insert({fileName, newList});
        }
        // read the number of expected hashes
        getline(sStream, segment, '\n');
        int numHashes = stoi(segment);

        // check if file exists
        if(fList->find(fileName) == fList->end()){
            unordered_map<int, string> myMap;
            fList->insert({fileName, file(numHashes, myMap)});
            for(int j = 0; j < numHashes; j++){
                getline(sStream, segment, '\n');
                int index = stoi(segment);
                getline(sStream, segment, '\n');
                string crtHash = segment;
                fList->at(fileName).hashes.insert({index, crtHash});
            }
        }else{
            for(int j = 0; j < numHashes; j++){
                getline(sStream, segment, '\n');
                getline(sStream, segment, '\n');
            }
        }
    }
    // see how many clients we expect to be downloading
    getline(sStream, segment, '\n');
    nFiles = stoi(segment);
    if(nFiles != 0)
        *npeers += 1;
}
// send the swarm of a file to a client
string sendSwarm(unordered_map<string, vector<int>> swarmList, int destination){
    int size;
    MPI_Recv(&size, 1, MPI_INT, destination, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
	char buf[size];
	MPI_Recv(buf, size, MPI_CHAR, destination, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

    string fileName(buf);
    vector<int> swarm = swarmList[fileName];
    
    int* array = &swarm[0];
    size = swarm.size();

    MPI_Send(&size, 1, MPI_INT, destination, TRACKER_TAG, MPI_COMM_WORLD);
    MPI_Send(array, size, MPI_INT, destination, TRACKER_TAG, MPI_COMM_WORLD);
    return fileName;
}
// send the hashes of a file to a client
void sendHashes(unordered_map<string, file> fileList, string fileName, int destination){
    file crtFile = fileList.at(fileName);
    string buf;
    buf += to_string(crtFile.numHashes) + "\n";
    // add the hashes
    int cnt = 0;
    for(auto i : crtFile.hashes){
        // add the index of the hash
        if(cnt < crtFile.numHashes){
            buf += to_string(i.first) + "\n";
            buf += i.second + "\n";
        }
    }
    int size = buf.size();
    MPI_Send(&size, 1, MPI_INT, destination, HASH_TAG + destination, MPI_COMM_WORLD);
    MPI_Send(buf.c_str(), size, MPI_CHAR, destination, HASH_TAG + destination, MPI_COMM_WORLD);
}

// notifies all upload clients to stop
void sendEndMsg(int numtasks){
    int msg = ENDALL;
    for(int i = 1; i < numtasks; i++){
        MPI_Send(&msg, 1, MPI_INT, i, DOWN_TAG, MPI_COMM_WORLD);
    }
}
void tracker(int numtasks, int rank) {
    // use an extra unordered map to check for the list of people who have that file
    unordered_map<string, vector<int>> swarmList;
    int numPeers = 0;
    unordered_map<string, file> fileList;
    // receive the list
    for(int i = 1; i < numtasks; i++){
        int size;
        MPI_Recv(&size, 1, MPI_INT, i, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
	    char buf[size];
	    MPI_Recv(buf, size, MPI_CHAR, i, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
        string list(buf);
        parse_list(list, i, &swarmList, &fileList, &numPeers);
    }
    // send confirmation to start
    for(int i = 1; i < numtasks; i++){
        int answer = 1;
        MPI_Send(&answer, 1, MPI_INT, i, TRACKER_TAG, MPI_COMM_WORLD);
    }

    bool isDone = false;
    while(!isDone){
        int msg;
        MPI_Status status;
		MPI_Recv(&msg, 1, MPI_INT, MPI_ANY_SOURCE, TRACKER_TAG, MPI_COMM_WORLD, &status);
        if(msg == GIVEMESWARM){
            string fileName = sendSwarm(swarmList, status.MPI_SOURCE);
            sendHashes(fileList, fileName, status.MPI_SOURCE);
        }
        else if(msg == REFRESHSWARM){
            string fileName = sendSwarm(swarmList, status.MPI_SOURCE);
        }
        else if(msg == ADDMETOSWARM) {
            // receive file name
            int size, source = status.MPI_SOURCE;
            MPI_Recv(&size, 1, MPI_INT, source, DONE_TAG, MPI_COMM_WORLD, &status);
            char buf[size];
            MPI_Recv(buf, size, MPI_CHAR, source, DONE_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);

            // add the sender to the swarm
            string fileName(buf);
            fileName = fileName.substr(0, size);
            swarmList.at(fileName).push_back(status.MPI_SOURCE);
        } else if (msg == DONEALL){
            numPeers--;
            if(numPeers == 0){
                sendEndMsg(numtasks);
                isDone = true;
            }
        }
    }
}

string makeMessage(unordered_map<string, file> files, vector<string> wantedFiles){
    string msg;
    // first add the number of files
    msg += to_string(files.size()) + "\n";
    for(auto i : files){
        // add the name of the file
        msg += i.first + "\n";
        // add the number of hashes
        msg += to_string(i.second.numHashes) + "\n";
        // add the hashes
        for(auto j : i.second.hashes){
            // add the index of the hash
            msg += to_string(j.first) + "\n";
            msg += j.second + "\n";
        }
    }
    // add the files we want too
    // in reality we didn't really use this but it's fine to keep it
    msg += to_string(wantedFiles.size()) + "\n";
    for(auto i : wantedFiles){
        msg += i + "\n";
    }
    return msg;
}

void peer(int numtasks, int rank) {
    pthread_t download_thread;
    pthread_t upload_thread;
    void *status;
    int r;
    int numFilesOwned, numFilesWanted;
    string fileName;
    fileName = "in" + to_string(rank) + ".txt";
    // where we remember the files we own
    unordered_map<string, file> ownedFiles;

    // files we want
    vector<string> wantedFiles;
    ifstream f1(fileName);
    
    f1>>numFilesOwned;
    for(int i = 0; i < numFilesOwned; i++){
        string fileName;
        int numHashes;
        f1>>fileName>>numHashes;

        // create a new file structure
        unordered_map<int, string> crtFileHashes;
        file newFile = file(numHashes, crtFileHashes);
        // read the hashes
        for(int j = 0; j < numHashes; j++){
            string crtHash;
            f1>>crtHash;
            newFile.hashes.insert({j, crtHash});
        }
        ownedFiles.insert({fileName, newFile});
    }

    f1>>numFilesWanted;
    for(int i = 0; i < numFilesWanted; i++){
        string crtFile;
        f1>>crtFile;
        wantedFiles.push_back(crtFile);
    }

    string msg = makeMessage(ownedFiles, wantedFiles);
    int size = msg.size();

    // send the size first so the tracker knows how much to receive
	MPI_Send(&size, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);
    MPI_Send(msg.c_str(), size, MPI_CHAR, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD);


    // wait to receive response
    threadArgs myArgs;
    myArgs.index = rank;
    myArgs.ownedFiles = &ownedFiles;
    myArgs.wantedFiles = wantedFiles;
    int answer;
	MPI_Recv(&answer, 1, MPI_INT, TRACKER_RANK, TRACKER_TAG, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    if(answer != 1){
        exit(-1);
    }

    r = pthread_create(&download_thread, NULL, download_thread_func, (void *) &myArgs);
    if (r) {
        printf("Eroare la crearea thread-ului de download\n");
        exit(-1);
    }

    r = pthread_create(&upload_thread, NULL, upload_thread_func, (void *) &myArgs);
    if (r) {
        printf("Eroare la crearea thread-ului de upload\n");
        exit(-1);
    }

    r = pthread_join(download_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de download\n");
        exit(-1);
    }

    r = pthread_join(upload_thread, &status);
    if (r) {
        printf("Eroare la asteptarea thread-ului de upload\n");
        exit(-1);
    }
}
 
int main (int argc, char *argv[]) {
    int numtasks, rank;
 
    int provided;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);
    if (provided < MPI_THREAD_MULTIPLE) {
        fprintf(stderr, "MPI nu are suport pentru multi-threading\n");
        exit(-1);
    }
    MPI_Comm_size(MPI_COMM_WORLD, &numtasks);
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);

    if (rank == TRACKER_RANK) {
        tracker(numtasks, rank);
    } else {
        peer(numtasks, rank);
    }
    MPI_Finalize();
}
