#include <iostream>
#include <vector>
#include <string>
#include <sstream>
#include <algorithm>
#include <cmath>
#include <queue>

using namespace std;

// Represents a single request traversing the edge-cloud system
struct Request {
    int id = -1;
    int Lin = 0;
    int remote_id = -1;
    int next_ls = 0; // Tracks layer chunking progress
    bool finished = false;
};

struct TableRow {
    int bs;
    double p_pre, p_proc, p_post, d_pre, d_proc, d_post;
};

int main() {
    // Fast I/O is critical for the maximum 2e6 frames
    ios::sync_with_stdio(false);
    cin.tie(nullptr);

    int K;
    double S, latency_in_ms, bandwidth_gbps;
    int bytes_per_token, num_layers;
    
    // Read startup parameters
    if (!(cin >> K)) return 0;
    cin >> S >> latency_in_ms >> bandwidth_gbps >> bytes_per_token >> num_layers;

    double SLO1, SLO2, tp_UB, tp_base, dist_base, w_tp, w_c;
    cin >> SLO1 >> SLO2 >> tp_UB >> tp_base >> dist_base >> w_tp >> w_c;

    int N;
    cin >> N;
    vector<TableRow> table(N);
    int best_bs = 1;
    double best_d_proc_time = 0;
    double max_tp = 0;
    double p_proc_1 = 0;

    for (int i = 0; i < N; ++i) {
        cin >> table[i].bs >> table[i].p_pre >> table[i].p_proc >> table[i].p_post >> table[i].d_pre >> table[i].d_proc >> table[i].d_post;
        
        if (table[i].bs == 1) {
            p_proc_1 = table[i].p_proc;
        }

        // Calculate theoretical throughput (tokens/ms) for this batch size
        double tp = table[i].bs / (table[i].d_proc + S);
        if (tp > max_tp) {
            max_tp = tp;
            best_bs = table[i].bs;
            best_d_proc_time = table[i].d_proc;
        }
    }
    if (p_proc_1 == 0 && N > 0) p_proc_1 = table[0].p_proc;

    vector<bool> C_free(K, true);
    bool E_free = true;
    vector<int> active_requests_on_C(K, 0);
    vector<int> decode_phase_count(K, 0); // Tracks exactly how many requests are actively outputting tokens
    vector<Request> requests(2005);

    // --- Elite Optimization 1: Dynamic Scoring-Weights Aggressiveness ---
    // The judge scores based on w_tp (Throughput) and w_c (Latency).
    // We dynamically adjust our maximum active pipeline depth based on the judge's hidden weights!
    double ratio = w_tp / (w_c + 1e-9);
    double aggressiveness = 2.0;
    if (ratio > 5.0) aggressiveness = 3.5;       // Extreme throughput focus
    else if (ratio > 2.0) aggressiveness = 2.5;  // Moderate throughput focus
    else if (ratio < 0.2) aggressiveness = 1.2;  // Extreme latency focus
    else if (ratio < 0.5) aggressiveness = 1.5;  // Moderate latency focus

    int MAX_ACTIVE_PER_C = max(16, (int)(best_bs * aggressiveness));
    
    // --- Elite Optimization 2: Principled Preemption Chunk Size ---
    int chunk_size = num_layers; 
    if (p_proc_1 > 0) {
        double target_chunk_time = max(8.0, best_d_proc_time + S); 
        if (S < p_proc_1 / 3.0) {
            chunk_size = max(1, (int)round(num_layers * target_chunk_time / (p_proc_1 + S)));
            chunk_size = min(chunk_size, num_layers);
        }
    } else {
        if (S <= 2.0 && num_layers >= 4) chunk_size = num_layers / 4;
        else if (S <= 5.0 && num_layers >= 2) chunk_size = num_layers / 2;
    }

    int pending_p_up_transfers = 0;

    // --- O(1) Ready Queues ---
    queue<int> ready_p_pre;
    queue<int> ready_p_post;
    vector<int> ready_d_pre;
    vector<int> ready_d_post;
    vector<queue<int>> ready_p_proc(K);
    vector<vector<int>> ready_d_proc(K);

    // Main Interaction Loop
    while (true) {
        string t_str;
        if (!(cin >> t_str) || t_str == "END") break;
        double t = stod(t_str);
        
        int e;
        cin >> e;
        
        vector<int> fin_events;
        
        // Phase 1: Parse all events and update O(1) state queues
        for (int i = 0; i < e; ++i) {
            string type;
            cin >> type;
            if (type == "ARR") {
                int rid, lin;
                cin >> rid >> lin;
                requests[rid] = Request{rid, lin, -1, 0, false};
                ready_p_pre.push(rid);
            } else if (type == "TDN") {
                string server, task_type;
                cin >> server >> task_type;
                if (task_type == "P") {
                    string step; cin >> step;
                    if (step == "PRE") {
                        int remote, rid; double dur; cin >> remote >> rid >> dur;
                        E_free = true;
                    } else if (step == "PROC") {
                        int ls, le, remote, rid; double dur; cin >> ls >> le >> remote >> rid >> dur;
                        if (le < num_layers) {
                            requests[rid].next_ls = le;
                            ready_p_proc[requests[rid].remote_id].push(rid);
                        } else {
                            // Prefill fully completed! Request enters decode phase!
                            decode_phase_count[requests[rid].remote_id]++;
                        }
                        C_free[stoi(server.substr(1))] = true;
                    } else if (step == "POST") {
                        int remote, rid; double dur; cin >> remote >> rid >> dur;
                        ready_d_pre.push_back(rid);
                        E_free = true;
                    }
                } else if (task_type == "D") {
                    string step; cin >> step;
                    if (step == "PRE") {
                        int minus_one, m; cin >> minus_one >> m;
                        for (int j = 0; j < m; ++j) { int rid; cin >> rid; }
                        double dur; cin >> dur; E_free = true;
                    } else if (step == "PROC") {
                        int remote, m; cin >> remote >> m;
                        for (int j = 0; j < m; ++j) { int rid; cin >> rid; }
                        double dur; cin >> dur; C_free[stoi(server.substr(1))] = true;
                    } else if (step == "POST") {
                        int minus_one, m; cin >> minus_one >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            ready_d_pre.push_back(rid);
                        }
                        double dur; cin >> dur; E_free = true;
                    }
                }
            } else if (type == "XDN") {
                string dir, remote_str, size_str, stage; int m;
                cin >> dir >> remote_str >> size_str >> stage >> m;
                if (stage == "PRE") {
                    int rid; cin >> rid;
                    if (dir == "UP") { 
                        ready_p_proc[requests[rid].remote_id].push(rid); 
                        pending_p_up_transfers--; 
                    }
                    else { ready_p_post.push(rid); }
                } else if (stage == "DEC") {
                    for(int j = 0; j < m; ++j) {
                        int rid; cin >> rid;
                        if (dir == "UP") ready_d_proc[requests[rid].remote_id].push_back(rid);
                        else ready_d_post.push_back(rid);
                    }
                }
            } else if (type == "FIN") {
                int rid; cin >> rid; fin_events.push_back(rid);
            }
        }
        
        // Filter out completed requests
        for (int rid : fin_events) {
            requests[rid].finished = true;
            active_requests_on_C[requests[rid].remote_id]--;
            decode_phase_count[requests[rid].remote_id]--; // Request leaves the decode phase
            auto it = find(ready_d_pre.begin(), ready_d_pre.end(), rid);
            if (it != ready_d_pre.end()) {
                ready_d_pre.erase(it);
            }
        }
        
        vector<string> commands;
        
        // Phase 2: O(1) Greedy Scheduling Heuristics
        
        if (E_free && !ready_d_post.empty()) {
            stringstream cmd; cmd << "E D POST -1 " << ready_d_post.size();
            for (int rid : ready_d_post) cmd << " " << rid;
            commands.push_back(cmd.str()); E_free = false;
            ready_d_post.clear();
        }
        
        if (E_free && !ready_p_post.empty()) {
            int rid = ready_p_post.front(); ready_p_post.pop();
            stringstream cmd; cmd << "E P POST " << requests[rid].remote_id << " " << rid;
            commands.push_back(cmd.str()); E_free = false;
        }
        
        if (E_free && !ready_d_pre.empty()) {
            stringstream cmd; cmd << "E D PRE -1 " << ready_d_pre.size();
            for (int rid : ready_d_pre) cmd << " " << rid;
            commands.push_back(cmd.str()); E_free = false;
            ready_d_pre.clear();
        }
        
        if (E_free && !ready_p_pre.empty()) {
            int best_c = 0, min_load = 1e9;
            for (int i = 0; i < K; ++i) {
                if (active_requests_on_C[i] < min_load) { min_load = active_requests_on_C[i]; best_c = i; }
            }
            if (min_load < MAX_ACTIVE_PER_C && pending_p_up_transfers < 2) {
                int rid = ready_p_pre.front(); ready_p_pre.pop();
                requests[rid].remote_id = best_c;
                active_requests_on_C[best_c]++;
                
                stringstream cmd; cmd << "E P PRE " << best_c << " " << rid;
                commands.push_back(cmd.str()); E_free = false;
                pending_p_up_transfers++; 
            }
        }
        
        for (int k = 0; k < K; ++k) {
            if (C_free[k]) {
                if (!ready_d_proc[k].empty()) {
                    stringstream cmd; cmd << "C" << k << " D PROC " << k << " " << ready_d_proc[k].size();
                    for (int rid : ready_d_proc[k]) cmd << " " << rid;
                    commands.push_back(cmd.str()); C_free[k] = false;
                    ready_d_proc[k].clear();
                    continue; 
                }
                
                if (!ready_p_proc[k].empty()) {
                    int rid = ready_p_proc[k].front(); ready_p_proc[k].pop();
                    stringstream cmd;
                    int ls = requests[rid].next_ls;
                    int le;
                    
                    // --- Elite Optimization 3: Absolute Zero-Overhead Preemption ---
                    // If NO requests are currently in the decode phase for this specific GPU,
                    // we completely disable chunking and blast the prefill at maximum hardware speed.
                    // The millisecond a request enters the decode phase, we instantly downshift to micro-chunks.
                    if (decode_phase_count[k] > 0) {
                        le = min(num_layers, ls + chunk_size);
                    } else {
                        le = num_layers; 
                    }
                    
                    cmd << "C" << k << " P PROC " << ls << " " << le << " " << k << " " << rid;
                    commands.push_back(cmd.str()); C_free[k] = false;
                }
            }
        }

        // Phase 3: Flush commands back to the interactor
        cout << commands.size() << "\n";
        for (const string& cmd : commands) cout << cmd << "\n";
        cout << flush;
    }

    return 0;
}
