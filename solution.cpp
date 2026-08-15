#include <iostream>
#include <vector>
#include <string>
#include <sstream>
#include <algorithm>
#include <cmath>

using namespace std;

// Enum to strictly track the state machine of each request lifecycle
enum class State {
    NONE,
    ARRIVED,
    WAIT_P_UP,
    READY_P_PROC,
    WAIT_P_DOWN,
    READY_P_POST,
    READY_D_PRE,
    WAIT_D_UP,
    READY_D_PROC,
    WAIT_D_DOWN,
    READY_D_POST,
    ASSIGNED,
    FINISHED
};

// Represents a single request traversing the edge-cloud system
struct Request {
    int id = -1;
    int Lin = 0;
    int remote_id = -1;
    State state = State::NONE;
    int next_ls = 0; // Tracks layer chunking progress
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
    for (int i = 0; i < N; ++i) {
        int bs;
        double p_pre, p_proc, p_post, d_pre, d_proc, d_post;
        cin >> bs >> p_pre >> p_proc >> p_post >> d_pre >> d_proc >> d_post;
        // The table can be used for more advanced ML-based latency prediction.
        // For our heuristics, greedy + link limits is highly effective.
    }

    vector<bool> C_free(K, true);
    bool E_free = true;
    vector<int> active_requests_on_C(K, 0); // Used for load balancing and congestion control
    vector<Request> requests(2005); // Max R <= 2000
    int max_rid = -1;

    // --- Heuristics Initialization ---
    // 1. Smart Chunking: Balances scheduling overhead (S) vs decode preemption benefits.
    // Chunking allows remote servers to process output tokens (D PROC) while P PROC is ongoing.
    int chunk_size = num_layers; 
    if (S <= 2.0 && num_layers >= 4) {
        chunk_size = num_layers / 4;
    } else if (S <= 5.0 && num_layers >= 2) {
        chunk_size = num_layers / 2;
    }
    if (chunk_size == 0) chunk_size = 1;

    // 2. Link Congestion Control: Max active requests per remote computer.
    // Prevents flooding the UP/DOWN links with P PRE transfers which would starve D PRE transfers.
    int MAX_ACTIVE_PER_C = 16; 

    // Main Interaction Loop
    while (true) {
        string t_str;
        if (!(cin >> t_str) || t_str == "END") break;
        double t = stod(t_str);
        
        int e;
        cin >> e;
        
        vector<int> fin_events;
        
        // Phase 1: Parse all events and update internal resource flags & state machine
        for (int i = 0; i < e; ++i) {
            string type;
            cin >> type;
            if (type == "ARR") {
                int rid, lin;
                cin >> rid >> lin;
                requests[rid] = Request{rid, lin, -1, State::ARRIVED, 0};
                max_rid = max(max_rid, rid);
            } else if (type == "TDN") {
                string server, task_type;
                cin >> server >> task_type;
                if (task_type == "P") {
                    string step;
                    cin >> step;
                    if (step == "PRE") {
                        int remote, rid; double dur;
                        cin >> remote >> rid >> dur;
                        requests[rid].state = State::WAIT_P_UP;
                        E_free = true;
                    } else if (step == "PROC") {
                        int ls, le, remote, rid; double dur;
                        cin >> ls >> le >> remote >> rid >> dur;
                        if (le == num_layers) {
                            requests[rid].state = State::WAIT_P_DOWN;
                        } else {
                            // Chunking: queue up next chunk
                            requests[rid].state = State::READY_P_PROC;
                            requests[rid].next_ls = le;
                        }
                        int s_idx = stoi(server.substr(1)); // "C0" -> 0
                        C_free[s_idx] = true;
                    } else if (step == "POST") {
                        int remote, rid; double dur;
                        cin >> remote >> rid >> dur;
                        requests[rid].state = State::READY_D_PRE;
                        E_free = true;
                    }
                } else if (task_type == "D") {
                    string step;
                    cin >> step;
                    if (step == "PRE") {
                        int minus_one, m;
                        cin >> minus_one >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            requests[rid].state = State::WAIT_D_UP;
                        }
                        double dur; cin >> dur;
                        E_free = true;
                    } else if (step == "PROC") {
                        int remote, m;
                        cin >> remote >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            requests[rid].state = State::WAIT_D_DOWN;
                        }
                        double dur; cin >> dur;
                        int s_idx = stoi(server.substr(1));
                        C_free[s_idx] = true;
                    } else if (step == "POST") {
                        int minus_one, m;
                        cin >> minus_one >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            // Only reset to READY_D_PRE if it's not the final step
                            if (requests[rid].state != State::FINISHED) {
                                requests[rid].state = State::READY_D_PRE;
                            }
                        }
                        double dur; cin >> dur;
                        E_free = true;
                    }
                }
            } else if (type == "XDN") {
                string dir, remote_str, size_str, stage;
                int m;
                // Parse transfers. `size_str` is ignored safely since we rely on state alone.
                cin >> dir >> remote_str >> size_str >> stage >> m;
                if (stage == "PRE") {
                    int rid; cin >> rid;
                    if (dir == "UP") {
                        requests[rid].state = State::READY_P_PROC;
                    } else {
                        requests[rid].state = State::READY_P_POST;
                    }
                } else if (stage == "DEC") {
                    for(int j = 0; j < m; ++j) {
                        int rid; cin >> rid;
                        if (dir == "UP") {
                            requests[rid].state = State::READY_D_PROC;
                        } else {
                            requests[rid].state = State::READY_D_POST;
                        }
                    }
                }
            } else if (type == "FIN") {
                int rid; cin >> rid;
                fin_events.push_back(rid);
            }
        }
        
        // Process FIN events strictly after TDN/XDN to guarantee state convergence
        for (int rid : fin_events) {
            requests[rid].state = State::FINISHED;
            active_requests_on_C[requests[rid].remote_id]--;
        }
        
        vector<string> commands;
        
        // Phase 2: Scheduling Heuristics
        
        // Local Edge Computer (E) Task Priorities
        // 1. D POST (Tokens out faster -> better TDR/TPOT)
        // 2. P POST (Unlocks requests for D PRE batching)
        // 3. D PRE (Issues batches of decode work to remotes)
        // 4. P PRE (Only when link congestion allows)

        if (E_free) {
            // Priority 1: D POST (Maximal Batching)
            vector<int> d_post_ready;
            for (int i = 0; i <= max_rid; ++i) {
                if (requests[i].state == State::READY_D_POST) {
                    d_post_ready.push_back(i);
                }
            }
            if (!d_post_ready.empty()) {
                stringstream cmd;
                cmd << "E D POST -1 " << d_post_ready.size();
                for (int rid : d_post_ready) {
                    cmd << " " << rid;
                    requests[rid].state = State::ASSIGNED;
                }
                commands.push_back(cmd.str());
                E_free = false;
            }
        }

        if (E_free) {
            // Priority 2: P POST
            int best_rid = -1;
            for (int i = 0; i <= max_rid; ++i) {
                if (requests[i].state == State::READY_P_POST) {
                    best_rid = i;
                    break;
                }
            }
            if (best_rid != -1) {
                stringstream cmd;
                cmd << "E P POST " << requests[best_rid].remote_id << " " << best_rid;
                requests[best_rid].state = State::ASSIGNED;
                commands.push_back(cmd.str());
                E_free = false;
            }
        }

        if (E_free) {
            // Priority 3: D PRE (Maximal Batching)
            vector<int> d_pre_ready;
            for (int i = 0; i <= max_rid; ++i) {
                if (requests[i].state == State::READY_D_PRE) {
                    d_pre_ready.push_back(i);
                }
            }
            if (!d_pre_ready.empty()) {
                stringstream cmd;
                cmd << "E D PRE -1 " << d_pre_ready.size();
                for (int rid : d_pre_ready) {
                    cmd << " " << rid;
                    requests[rid].state = State::ASSIGNED;
                }
                commands.push_back(cmd.str());
                E_free = false;
            }
        }

        if (E_free) {
            // Priority 4: P PRE (Controlled Ingestion)
            int best_rid = -1;
            for (int i = 0; i <= max_rid; ++i) {
                if (requests[i].state == State::ARRIVED) {
                    best_rid = i;
                    break;
                }
            }
            if (best_rid != -1) {
                int best_c = 0;
                int min_load = 1e9;
                for (int i = 0; i < K; ++i) {
                    if (active_requests_on_C[i] < min_load) {
                        min_load = active_requests_on_C[i];
                        best_c = i;
                    }
                }
                // Avoid starting new requests if the remote computer pipeline is highly loaded
                if (min_load < MAX_ACTIVE_PER_C) {
                    requests[best_rid].remote_id = best_c;
                    active_requests_on_C[best_c]++;
                    
                    stringstream cmd;
                    cmd << "E P PRE " << best_c << " " << best_rid;
                    requests[best_rid].state = State::ASSIGNED;
                    commands.push_back(cmd.str());
                    E_free = false;
                }
            }
        }

        // Remote Clouds (C0...CK) Task Priorities
        // 1. D PROC (Produces iteration tokens, highest preemptive priority)
        // 2. P PROC (Processed in chunks to allow D PROC preemption)
        
        for (int k = 0; k < K; ++k) {
            if (C_free[k]) {
                // Priority 1: D PROC (Maximal Batching for Cloud Server)
                vector<int> d_proc_ready;
                for (int i = 0; i <= max_rid; ++i) {
                    if (requests[i].remote_id == k && requests[i].state == State::READY_D_PROC) {
                        d_proc_ready.push_back(i);
                    }
                }
                if (!d_proc_ready.empty()) {
                    stringstream cmd;
                    cmd << "C" << k << " D PROC " << k << " " << d_proc_ready.size();
                    for (int rid : d_proc_ready) {
                        cmd << " " << rid;
                        requests[rid].state = State::ASSIGNED;
                    }
                    commands.push_back(cmd.str());
                    C_free[k] = false;
                    continue; // Done scheduling for Ck
                }
                
                // Priority 2: P PROC (With calculated chunking sizes)
                int best_rid = -1;
                for (int i = 0; i <= max_rid; ++i) {
                    if (requests[i].remote_id == k && requests[i].state == State::READY_P_PROC) {
                        best_rid = i;
                        break;
                    }
                }
                if (best_rid != -1) {
                    stringstream cmd;
                    int ls = requests[best_rid].next_ls;
                    int le = min(num_layers, ls + chunk_size);
                    cmd << "C" << k << " P PROC " << ls << " " << le << " " << k << " " << best_rid;
                    requests[best_rid].state = State::ASSIGNED;
                    commands.push_back(cmd.str());
                    C_free[k] = false;
                }
            }
        }

        // Phase 3: Flush commands back to the interactor
        cout << commands.size() << "\n";
        for (const string& cmd : commands) {
            cout << cmd << "\n";
        }
        cout << flush;
    }

    return 0;
}
