#include <iostream>
#include <cstring>
#include <string>
#include <mutex>
#include <thread>
#include <ctime>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

using namespace std;

const int TCP_PORT = 5000;
const int UDP_PORT = 6000;
const int MAX_CLIENTS = 64;    // increase if needed
const int MAX_CRED = 16;

string now_ts(){
    time_t t = time(NULL);
    char buf[64];
    strftime(buf, sizeof(buf), "%F %T", localtime(&t));
    return string(buf);
}

void log_info(const string &s){ cout << "[" << now_ts() << "] [INFO] " << s << endl; }
void log_success(const string &s){ cout << "[" << now_ts() << "] [OK] " << s << endl; }
void log_warn(const string &s){ cout << "[" << now_ts() << "] [WARN] " << s << endl; }
void log_error(const string &s){ cout << "[" << now_ts() << "] [ERROR] " << s << endl; }

// ----------------- Credentials (fixed array) -----------------
struct Cred { char campus[32]; char pass[64]; };
Cred credentials[] = {
    {"Islamabad","NU-ISB-123"},
    {"Lahore","NU-LHR-123"},
    {"Karachi","NU-KHI-123"},
    {"Peshawar","NU-PSW-123"},
    {"CFD","NU-CFD-123"},
    {"Multan","NU-MLT-123"}
};
const int CRED_COUNT = sizeof(credentials)/sizeof(credentials[0]);

// Static IP mapping for campuses (one IP per campus)
// Order matches the `credentials` array above. Update addresses as needed.
const char* CAMPUS_IPS[] = {
    "10.0.1.11", // Islamabad
    "10.0.1.12", // Lahore
    "10.0.1.13", // Karachi
    "10.0.1.14", // Peshawar
    "10.0.1.15", // CFD
    "10.0.1.16"  // Multan
};
const int CAMPUS_IP_COUNT = sizeof(CAMPUS_IPS)/sizeof(CAMPUS_IPS[0]);

// return static IP string for campus name, empty string if not found
string campus_ip_for(const char* campus){
    for(int i=0;i<CRED_COUNT;++i){
        if(strcmp(credentials[i].campus, campus)==0){
            if(i < CAMPUS_IP_COUNT) return string(CAMPUS_IPS[i]);
            break;
        }
    }
    return string();
}

bool check_credential(const char *campus, const char *pass){
    for(int i=0;i<CRED_COUNT;++i){
        if(strcmp(credentials[i].campus, campus)==0 && strcmp(credentials[i].pass, pass)==0) return true;
    }
    return false;
}

// ----------------- Client storage (array) -----------------
struct ClientInfo {
    int tcpSock;
    sockaddr_in udpAddr;
    time_t lastHeartbeat;
    char campus[32];
    char lastSeenIP[64];
    int lastSeenPort;
    ClientInfo(){ tcpSock = -1; memset(&udpAddr,0,sizeof(udpAddr)); lastHeartbeat=0; campus[0]=0; lastSeenIP[0]=0; lastSeenPort=0; }
};

ClientInfo clients[MAX_CLIENTS];

// find index by campus name, -1 if not found
int find_client_index(const char *campus){
    for(int i=0;i<MAX_CLIENTS;++i){
        if(clients[i].campus[0] && strcmp(clients[i].campus, campus)==0) return i;
    }
    return -1;
}

// create or return existing index; -1 if no space
int ensure_client(const char *campus){
    int idx = find_client_index(campus);
    if(idx!=-1) return idx;
    for(int i=0;i<MAX_CLIENTS;++i){
        if(clients[i].campus[0]==0){
            strncpy(clients[i].campus, campus, sizeof(clients[i].campus)-1);
            clients[i].tcpSock = -1;
            clients[i].lastHeartbeat = 0;
            clients[i].lastSeenIP[0]=0;
            clients[i].lastSeenPort=0;
            return i;
        }
    }
    return -1;
}

// ----------------- Message log as singly-linked list -----------------
struct Message {
    char timestamp[32];
    char fromCampus[32];
    char fromDept[64];
    char toCampus[32];
    char text[512];
    Message* next;
};
Message* msgHead = nullptr;
Message* msgTail = nullptr;

void push_message(const char* fromC, const char* dept, const char* toC, const char* text){
    Message* m = new Message();
    strncpy(m->timestamp, now_ts().c_str(), sizeof(m->timestamp)-1);
    strncpy(m->fromCampus, fromC, sizeof(m->fromCampus)-1);
    strncpy(m->fromDept, dept, sizeof(m->fromDept)-1);
    strncpy(m->toCampus, toC, sizeof(m->toCampus)-1);
    strncpy(m->text, text, sizeof(m->text)-1);
    m->next = nullptr;
    if(msgTail==nullptr){ msgHead = msgTail = m; }
    else { msgTail->next = m; msgTail = m; }
}

// print last N messages
void print_last_messages(int N){
    // count total
    int total = 0;
    for(Message* p = msgHead; p; p = p->next) ++total;
    int start = total - N; if(start < 0) start = 0;
    int idx = 0;
    for(Message* p = msgHead; p; p = p->next){
        if(idx >= start){
            cout << "[" << p->timestamp << "] " << p->fromCampus << "(" << p->fromDept << ") -> " << p->toCampus << ": " << p->text << "\n";
        }
        ++idx;
    }
}

// ----------------- Parsing helpers -----------------
void trim_inplace(string &s){
    while(!s.empty() && (s.back()=='\n' || s.back()=='\r')) s.pop_back();
}

int split_to_array(const string &s, char d, string out[], int maxOut){
    int idx=0; string cur;
    for(char c: s){
        if(c==d){ if(idx < maxOut) out[idx++] = cur; cur.clear(); }
        else cur.push_back(c);
    }
    if(idx < maxOut) out[idx++] = cur;
    return idx;
}

// ----------------- Globals & locks -----------------
mutex globalMtx;

// forward TCP payload to campus if connected
void forward_message_to(const char* toCampus, const string &payload){
    lock_guard<mutex> lk(globalMtx);
    int idx = find_client_index(toCampus);
    if(idx == -1 || clients[idx].tcpSock < 0){
        log_warn(string("Route failed: ") + toCampus + " not connected");
        return;
    }
    string out = payload + "\n";
    send(clients[idx].tcpSock, out.c_str(), (int)out.size(), 0);
    log_success(string("Routed message to ") + toCampus);
}

// ----------------- TCP client handler -----------------
void handle_tcp_client(int clientSock, string peerIP){
    char buf[4096];
    ssize_t n = recv(clientSock, buf, sizeof(buf)-1, 0);
    if(n<=0){ close(clientSock); return; }
    buf[n]=0; string auth = string(buf); trim_inplace(auth);
    if(auth.rfind("AUTH;",0) != 0){ close(clientSock); return; }
    string parts[8]; int pc = split_to_array(auth, ';', parts, 8);
    string campus="", pass="";
    for(int i=0;i<pc;++i){
        if(parts[i].rfind("CAMPUS:",0)==0) campus = parts[i].substr(7);
        if(parts[i].rfind("PASS:",0)==0) pass = parts[i].substr(5);
    }
    if(campus.empty() || pass.empty() || !check_credential(campus.c_str(), pass.c_str())){
        send(clientSock, "AUTH_FAIL\n", 10, 0);
        close(clientSock);
        log_error(string("Auth failed for connection from ") + peerIP);
        return;
    }
    // register
    {
        lock_guard<mutex> lk(globalMtx);
        int idx = ensure_client(campus.c_str());
        if(idx==-1){
            send(clientSock, "SERVER_FULL\n", 12, 0);
            close(clientSock);
            return;
        }
        clients[idx].tcpSock = clientSock;
        clients[idx].lastHeartbeat = time(NULL);
        strncpy(clients[idx].lastSeenIP, peerIP.c_str(), sizeof(clients[idx].lastSeenIP)-1);
    }
    send(clientSock, "AUTH_OK\n", 8, 0);
    log_success(string("[") + campus + "] authenticated from " + peerIP);

    // listen loop
    while(true){
        ssize_t r = recv(clientSock, buf, sizeof(buf)-1, 0);
        if(r<=0) break;
        buf[r]=0; string s = string(buf); trim_inplace(s);
        if(s.empty()) continue;
        if(s.rfind("SEND;",0)==0){
            string parts2[8]; int pc2 = split_to_array(s, ';', parts2, 8);
            string fromCampus="", toCampus="", dept="", msgText="";
            for(int i=0;i<pc2;++i){
                if(parts2[i].rfind("FROM:",0)==0) fromCampus = parts2[i].substr(5);
                if(parts2[i].rfind("TO:",0)==0) toCampus = parts2[i].substr(3);
                if(parts2[i].rfind("DEPT:",0)==0) dept = parts2[i].substr(5);
                if(parts2[i].rfind("MSG:",0)==0) msgText = parts2[i].substr(4);
            }
            push_message(fromCampus.c_str(), dept.c_str(), toCampus.c_str(), msgText.c_str());
            log_info(string("[MSG] ") + fromCampus + " -> " + toCampus + " (" + dept + "): " + msgText);
            string forward = string("MESSAGE;FROM:") + fromCampus + ";DEPT:" + dept + ";MSG:" + msgText;
            forward_message_to(toCampus.c_str(), forward);
        } else {
            log_warn(string("Unknown TCP payload: ") + s);
        }
    }

    // cleanup
    {
        lock_guard<mutex> lk(globalMtx);
        for(int i=0;i<MAX_CLIENTS;++i){
            if(clients[i].tcpSock == clientSock){
                log_warn(string("Client disconnected: ") + clients[i].campus);
                clients[i].tcpSock = -1;
                break;
            }
        }
    }
    close(clientSock);
}

// ----------------- TCP acceptor -----------------
void tcp_acceptor(int serverSock){
    while(true){
        sockaddr_in cli; socklen_t len = sizeof(cli);
        int newsock = accept(serverSock, (sockaddr*)&cli, &len);
        if(newsock < 0){ perror("accept"); continue; }
        string peer = inet_ntoa(cli.sin_addr);
        thread t(handle_tcp_client, newsock, peer);
        t.detach();
        log_info(string("Accepted TCP connection from ") + peer);
    }
}

// ----------------- UDP heartbeat listener -----------------
void udp_listener(){
    int usock = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in addr{}; addr.sin_family = AF_INET; addr.sin_addr.s_addr = INADDR_ANY; addr.sin_port = htons(UDP_PORT);
    if(bind(usock, (sockaddr*)&addr, sizeof(addr))<0){ perror("bind udp"); return; }
    char buf[1024]; sockaddr_in src; socklen_t sl = sizeof(src);
    while(true){
        ssize_t n = recvfrom(usock, buf, sizeof(buf)-1, 0, (sockaddr*)&src, &sl);
        if(n<=0) continue;
        buf[n]=0; string s = string(buf);
        // expect HEART;CAMPUS:Name
        if(s.rfind("HEART;",0)==0){
            string parts[8]; int pc = split_to_array(s, ';', parts, 8);
            string campus="";
            for(int i=0;i<pc;++i) if(parts[i].rfind("CAMPUS:",0)==0) campus = parts[i].substr(7);
            if(!campus.empty()){
                lock_guard<mutex> lk(globalMtx);
                int idx = ensure_client(campus.c_str());
                if(idx!=-1){
                    clients[idx].lastHeartbeat = time(NULL);
                    clients[idx].udpAddr = src;
                    strncpy(clients[idx].lastSeenIP, inet_ntoa(src.sin_addr), sizeof(clients[idx].lastSeenIP)-1);
                    clients[idx].lastSeenPort = ntohs(src.sin_port);
                    log_success(string("[HEARTBEAT] ") + campus + " @ " + clients[idx].lastSeenIP + ":" + to_string(clients[idx].lastSeenPort));
                }
            }
        } else {
            log_warn(string("UDP unknown: ") + s);
        }
    }
}

// ----------------- Admin console -----------------
void admin_console(){
    while(true){
        cout << "\n======= ADMIN CONSOLE =======\n";
        cout << "[1] View Connected Campuses\n[2] Broadcast Announcement\n[3] View Message Log (last 20)\n[4] Exit Admin\nChoice: ";
        string choice; getline(cin, choice);
        if(choice=="1"){
            lock_guard<mutex> lk(globalMtx);
            cout << "\n---- Connected Campuses ----\n";
            cout << "Campus\tStatus\tIP:Port\tLastHeartbeat\n";
            for(int i=0;i<MAX_CLIENTS;++i){
                if(clients[i].campus[0]==0) continue;
                string status = (clients[i].tcpSock>0) ? "ONLINE" : "OFFLINE";
                string ip = (clients[i].lastSeenIP[0]==0)? "N/A" : string(clients[i].lastSeenIP);
                string port = (clients[i].lastSeenPort==0)? "N/A" : to_string(clients[i].lastSeenPort);
                cout << clients[i].campus << "\t" << status << "\t" << ip << ":" << port << "\t" << (clients[i].lastHeartbeat? to_string((long)clients[i].lastHeartbeat) : string("N/A")) << "\n";
            }
        } else if(choice=="2"){
            cout << "Enter announcement to broadcast: ";
            string msg; getline(cin, msg);
            int usock = socket(AF_INET, SOCK_DGRAM, 0);
            lock_guard<mutex> lk(globalMtx);
            for(int i=0;i<MAX_CLIENTS;++i){
                if(clients[i].campus[0]==0) continue;
                if(clients[i].udpAddr.sin_addr.s_addr != 0){
                    string packet = string("BROADCAST;MSG:") + msg;
                    clients[i].udpAddr.sin_port = htons(UDP_PORT);
                    sendto(usock, packet.c_str(), packet.size(), 0, (sockaddr*)&clients[i].udpAddr, sizeof(clients[i].udpAddr));
                }
            }
            close(usock);
            log_info("Admin broadcast sent.");
        } else if(choice=="3"){
            lock_guard<mutex> lk(globalMtx);
            cout << "\n---- Recent Messages ----\n";
            print_last_messages(20);
        } else if(choice=="4"){ log_info("Exiting admin console"); break; }
        else cout << "Invalid choice.\n";
    }
}

// ----------------- Heartbeat monitor -----------------
void monitor_heartbeats(){
    while(true){
        sleep(5);
        lock_guard<mutex> lk(globalMtx);
        time_t now = time(NULL);
        for(int i=0;i<MAX_CLIENTS;++i){
            if(clients[i].campus[0]==0) continue;
            if(clients[i].lastHeartbeat==0) continue;
            if(now - clients[i].lastHeartbeat > 30){
                log_warn(string("No heartbeat from ") + clients[i].campus + " for >30s. Marking offline.");
            }
        }
    }
}

// ----------------- main -----------------
int main(){
    cout << "=== Islamabad Central Server ===" << endl;

    int serverSock = socket(AF_INET, SOCK_STREAM, 0);
    if(serverSock<0){ perror("socket"); return 1; }
    int opt=1; setsockopt(serverSock, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(serverSock, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    // attempt to bind to preferred port, otherwise try a small range of ports
    int listen_port = TCP_PORT;
    const int MAX_PORT_TRIES = 5;
    bool bound = false;
    sockaddr_in saddr{}; saddr.sin_family = AF_INET; saddr.sin_addr.s_addr = INADDR_ANY;
    for(int attempt=0; attempt<MAX_PORT_TRIES; ++attempt){
        saddr.sin_port = htons(listen_port);
        if(bind(serverSock, (sockaddr*)&saddr, sizeof(saddr))==0){ bound = true; break; }
        // bind failed; try next port
        log_warn(string("bind failed on port ") + to_string(listen_port) + ": " + strerror(errno));
        ++listen_port;
    }
    if(!bound){ log_error(string("Unable to bind TCP socket starting at port ") + to_string(TCP_PORT) + ". Is another server running?\n"); close(serverSock); return 1; }
    if(listen(serverSock, 10)<0){ perror("listen"); close(serverSock); return 1; }
    log_info("TCP listening on port " + to_string(listen_port));

    thread t_udp(udp_listener); t_udp.detach();
    thread t_admin(admin_console); t_admin.detach();
    thread t_mon(monitor_heartbeats); t_mon.detach();

    // accept loop (main thread)
    while(true){
        sockaddr_in cli; socklen_t len = sizeof(cli);
        int cs = accept(serverSock, (sockaddr*)&cli, &len);
        if(cs<0){ perror("accept"); continue; }
        string peer = inet_ntoa(cli.sin_addr);
        thread t(handle_tcp_client, cs, peer);
        t.detach();
    }

    close(serverSock);
    return 0;
}
