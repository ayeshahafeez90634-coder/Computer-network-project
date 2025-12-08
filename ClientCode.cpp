include <iostream>
#include <cstring>
#include <string>
#include <thread>
#include <mutex>
#include <sys/socket.h>
#include <sys/types.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

using namespace std;

const int TCP_PORT = 5000;
const int UDP_PORT = 6000;
const string SERVER_IP = "127.0.0.1"; // change to server VM IP if needed

mutex coutMtx;
mutex inboxMtx;

// Static IP mapping for campuses (kept in sync with server)
const char* CAMPUS_IPS[] = {
    "10.0.1.11", // Islamabad
    "10.0.1.12", // Lahore
    "10.0.1.13", // Karachi
    "10.0.1.14", // Peshawar
    "10.0.1.15", // CFD
    "10.0.1.16"  // Multan
};
const int CAMPUS_IP_COUNT = sizeof(CAMPUS_IPS)/sizeof(CAMPUS_IPS[0]);

string campus_ip_for(const char* campus){
    // simple mapping by campus string - attempt to match known campus names
    // If CAMPUS variable equals one of the known names, return corresponding IP
    const char* names[] = {"Islamabad","Lahore","Karachi","Peshawar","CFD","Multan"};
    for(int i=0;i<(int)CAMPUS_IP_COUNT;++i){
        if(strcmp(names[i], campus)==0) return string(CAMPUS_IPS[i]);
    }
    return string();
}

struct ListNode {
    char text[1024];
    ListNode* next;
    ListNode(){ text[0]=0; next=nullptr; }
};

ListNode* inboxHead = nullptr;
ListNode* inboxTail = nullptr;

ListNode* bcastHead = nullptr;
ListNode* bcastTail = nullptr;

char CAMPUS[32];
char PASSWORD[64];
int tcpSock = -1;
bool keepRunning = true;

string now_ts(){
    time_t t = time(NULL);
    char buf[64];
    strftime(buf,sizeof(buf), "%F %T", localtime(&t));
    return string(buf);
}

void safePrint(const string &s){
    lock_guard<mutex> lk(coutMtx);
    cout << s << endl;
}

// simple logging wrappers to match server style
void log_info(const string &s){ safePrint(string("[INFO] ") + s); }
void log_warn(const string &s){ safePrint(string("[WARN] ") + s); }
void log_error(const string &s){ safePrint(string("[ERROR] ") + s); }

// ----------------- Parsing helpers (same as server) -----------------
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

void push_inbox(const char* s){
    // kept for API compatibility; delegate to generic push_list
    ListNode* n = new ListNode();
    strncpy(n->text, s, sizeof(n->text)-1);
    n->next = nullptr;
    if(inboxTail==nullptr){ inboxHead = inboxTail = n; } else { inboxTail->next = n; inboxTail = n; }
}
void push_bcast(const char* s){
    ListNode* n = new ListNode();
    strncpy(n->text, s, sizeof(n->text)-1);
    n->next = nullptr;
    if(bcastTail==nullptr){ bcastHead = bcastTail = n; } else { bcastTail->next = n; bcastTail = n; }
}

// UDP heartbeat sender
void heartbeat_loop(){
    int usock = socket(AF_INET, SOCK_DGRAM, 0);
    // (original behavior) do not bind to a specific local IP; let OS choose source address

    sockaddr_in serv{}; serv.sin_family = AF_INET; serv.sin_port = htons(UDP_PORT);
    inet_pton(AF_INET, SERVER_IP.c_str(), &serv.sin_addr);
    while(keepRunning){
        string packet = string("HEART;CAMPUS:") + CAMPUS;
        sendto(usock, packet.c_str(), packet.size(), 0, (sockaddr*)&serv, sizeof(serv));
        sleep(10);
    }
    close(usock);
}

// UDP broadcast listener
void udp_broadcast_listener(){
    int usock = socket(AF_INET, SOCK_DGRAM, 0);
    sockaddr_in local{}; local.sin_family = AF_INET; local.sin_port = htons(UDP_PORT); local.sin_addr.s_addr = INADDR_ANY;
    if(bind(usock, (sockaddr*)&local, sizeof(local))<0){ perror("bind udp"); return; }
    char buf[4096];
    while(keepRunning){
        ssize_t n = recvfrom(usock, buf, sizeof(buf)-1, 0, NULL, NULL);
        if(n<=0) continue;
        buf[n]=0;
        string s = string(buf);
        if(s.rfind("BROADCAST;",0)==0){
            string msg = s.substr(10);
            string entry = now_ts() + " | " + msg;
            push_bcast(entry.c_str());
            safePrint(string("[BROADCAST] ") + msg);
        }
    }
    close(usock);
}

// tcp receiver
void tcp_receiver(){
    char buf[4096];
    while(keepRunning){
        ssize_t n = recv(tcpSock, buf, sizeof(buf)-1, 0);
        if(n<=0){
            safePrint("[!] Disconnected from server (TCP). Attempting reconnect...");
            close(tcpSock);
            // reconnect loop
            while(keepRunning){
                sleep(3);
                int s = socket(AF_INET, SOCK_STREAM, 0);
                sockaddr_in serv{}; serv.sin_family = AF_INET; serv.sin_port = htons(TCP_PORT);
                inet_pton(AF_INET, SERVER_IP.c_str(), &serv.sin_addr);
                if(connect(s, (sockaddr*)&serv, sizeof(serv))==0){
                    string auth = string("AUTH;CAMPUS:") + CAMPUS + string(";PASS:") + PASSWORD;
                    send(s, auth.c_str(), auth.size(), 0);
                    char rbuf[128]; ssize_t rn = recv(s, rbuf, sizeof(rbuf)-1, 0);
                    if(rn>0){ rbuf[rn]=0; string res = string(rbuf);
                        if(res.rfind("AUTH_OK",0)==0){
                            tcpSock = s;
                            safePrint("[+] Reconnected and authenticated.");
                            break;
                        }
                    }
                }
                close(s);
                safePrint("[...] reconnecting...");
            }
            continue;
        }
        buf[n]=0;
        string s = string(buf);
        if(s.rfind("MESSAGE;",0)==0){
            // parse using split_to_array (align with server logic)
            string from="", dept="", msg="";
            string parts[8]; int pc = split_to_array(s, ';', parts, 8);
            for(int i=0;i<pc;++i){
                if(parts[i].rfind("FROM:",0)==0) from = parts[i].substr(5);
                if(parts[i].rfind("DEPT:",0)==0) dept = parts[i].substr(5);
                if(parts[i].rfind("MSG:",0)==0) msg = parts[i].substr(4);
            }
            string entry = now_ts() + " | From: " + from + " (" + dept + "): " + msg;
            push_inbox(entry.c_str());
            safePrint(string("[INCOMING] ") + entry);
        } else {
            safePrint(string("[TCP] ") + s);
        }
    }
}

// connect and auth
bool connect_and_auth(){
    int s = socket(AF_INET, SOCK_STREAM, 0);
    sockaddr_in serv{}; serv.sin_family = AF_INET; serv.sin_port = htons(TCP_PORT);
    inet_pton(AF_INET, SERVER_IP.c_str(), &serv.sin_addr);
    if(connect(s, (sockaddr*)&serv, sizeof(serv))<0){ close(s); return false; }
    string auth = string("AUTH;CAMPUS:") + CAMPUS + string(";PASS:") + PASSWORD;
    send(s, auth.c_str(), auth.size(), 0);
    char buf[128]; ssize_t n = recv(s, buf, sizeof(buf)-1, 0);
    if(n<=0){ close(s); return false; }
    buf[n]=0; string res = string(buf);
    if(res.rfind("AUTH_OK",0)==0){ tcpSock = s; return true; }
    close(s); return false;
}

int main(){
    cout << "=== NU-Information Exchange System - Campus Client ===\n";
    cout << "Available Campuses: Islamabad, Lahore, Karachi, Peshawar, CFD, Multan\n";
    cout << "Enter campus name: ";
    string tmp; getline(cin, tmp);
    strncpy(CAMPUS, tmp.c_str(), sizeof(CAMPUS)-1);
    cout << "Enter password: "; getline(cin, tmp); strncpy(PASSWORD, tmp.c_str(), sizeof(PASSWORD)-1);

    safePrint("Connecting to server...");
    if(!connect_and_auth()){ safePrint("Authentication failed or server unreachable. Exiting."); return 1; }
    safePrint("Connected to server! Authentication successful!");

    keepRunning = true;

    thread hb(heartbeat_loop); hb.detach();
    thread ub(udp_broadcast_listener); ub.detach();
    thread tr(tcp_receiver); tr.detach();

    while(true){
        cout << "\n==== " << CAMPUS << " Campus Client ====\n";
        cout << "1. Send Message to Another Campus\n2. View Received Messages\n3. View Broadcasts\n4. Exit\nChoice: ";
        string ch; getline(cin, ch);
        if(ch=="1"){
            cout << "Available Campuses: Islamabad, Lahore, Karachi, Peshawar, CFD, Multan\n";
            cout << "Enter target campus: "; string tgt; getline(cin, tgt);
            cout << "Available Departments: Admissions, Academics, IT, Sports\n";
            cout << "Enter target department: "; string dept; getline(cin, dept);
            cout << "Enter your message: "; string msg; getline(cin, msg);
            string packet = string("SEND;FROM:") + CAMPUS + string(";TO:") + tgt + string(";DEPT:") + dept + string(";MSG:") + msg;
            send(tcpSock, packet.c_str(), packet.size(), 0);
            safePrint("Message sent.");
        } else if(ch=="2"){
            lock_guard<mutex> lk(inboxMtx);
            cout << "\n---- Inbox ----\n";
            if(inboxHead==nullptr) cout << "No messages.\n";
            else {
                int i=1;
                for(ListNode* p = inboxHead; p; p = p->next){
                    cout << i++ << ". " << p->text << "\n";
                }
            }
            cout << "---------------\n";
        } else if(ch=="3"){
            lock_guard<mutex> lk(inboxMtx);
            cout << "\n---- Broadcasts ----\n";
            if(bcastHead==nullptr) cout << "No broadcasts yet.\n";
            else {
                int i=1;
                for(ListNode* p = bcastHead; p; p = p->next){
                    cout << i++ << ". " << p->text << "\n";
                }
            }
            cout << "--------------------\n";
        } else if(ch=="4"){
            safePrint("Exiting client...");
            keepRunning = false;
            close(tcpSock);
            sleep(1);
            break;
        } else {
            safePrint("Invalid choice.");
        }
    }

    return 0;
}
