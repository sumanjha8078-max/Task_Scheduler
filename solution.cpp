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
    vector<Request> requests(2005);
    int max_rid = -1;

    // --- State Counters for O(1) Heuristic Evaluations (Avoids TLE) ---
    vector<int> ready_d_pre_count(K, 0);
    vector<int> ready_d_proc_count(K, 0);
    vector<int> wait_d_up_count(K, 0);
    vector<int> imminent_d_proc_count(K, 0); // Tracks requests moving through the pipeline towards D PROC

    auto set_state = [&](int rid, State new_state) {
        Request& req = requests[rid];
        // Remove from old state counts
        if (req.remote_id != -1) {
            int k = req.remote_id;
            State s = req.state;
            if (s == State::READY_D_PRE) ready_d_pre_count[k]--;
            if (s == State::READY_D_PROC) ready_d_proc_count[k]--;
            if (s == State::WAIT_D_UP) wait_d_up_count[k]--;
            if (s == State::WAIT_P_DOWN || s == State::READY_P_POST || s == State::READY_D_PRE || s == State::WAIT_D_UP) imminent_d_proc_count[k]--;
        }
        
        req.state = new_state;
        
        // Add to new state counts
        if (req.remote_id != -1) {
            int k = req.remote_id;
            State s = req.state;
            if (s == State::READY_D_PRE) ready_d_pre_count[k]++;
            if (s == State::READY_D_PROC) ready_d_proc_count[k]++;
            if (s == State::WAIT_D_UP) wait_d_up_count[k]++;
            if (s == State::WAIT_P_DOWN || s == State::READY_P_POST || s == State::READY_D_PRE || s == State::WAIT_D_UP) imminent_d_proc_count[k]++;
        }
    };

    // --- Advanced Heuristics Initialization ---
    // 1. Dynamic Max Active Requests (Load Control based on Task-Time Table)
    int MAX_ACTIVE_PER_C = max(8, (int)(best_bs * 1.5));
    
    // 2. Principled Chunking Size Calculation
    int optimal_small_chunk_size = num_layers; 
    if (p_proc_1 > 0) {
        double target_chunk_time = best_d_proc_time + S;
        if (S < p_proc_1 / 4.0) {
            optimal_small_chunk_size = max(1, (int)round(num_layers * target_chunk_time / (p_proc_1 + S)));
            optimal_small_chunk_size = min(optimal_small_chunk_size, num_layers);
        }
    }

    // 3. Link Congestion Control
    int pending_p_up_transfers = 0;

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
                        set_state(rid, State::WAIT_P_UP);
                        E_free = true;
                    } else if (step == "PROC") {
                        int ls, le, remote, rid; double dur;
                        cin >> ls >> le >> remote >> rid >> dur;
                        if (le == num_layers) {
                            set_state(rid, State::WAIT_P_DOWN);
                        } else {
                            set_state(rid, State::READY_P_PROC);
                            requests[rid].next_ls = le;
                        }
                        int s_idx = stoi(server.substr(1));
                        C_free[s_idx] = true;
                    } else if (step == "POST") {
                        int remote, rid; double dur;
                        cin >> remote >> rid >> dur;
                        set_state(rid, State::READY_D_PRE);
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
                            set_state(rid, State::WAIT_D_UP);
                        }
                        double dur; cin >> dur;
                        E_free = true;
                    } else if (step == "PROC") {
                        int remote, m;
                        cin >> remote >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            set_state(rid, State::WAIT_D_DOWN);
                        }
                        double dur; cin >> dur;
                        int s_idx = stoi(server.substr(1));
                        C_free[s_idx] = true;
                    } else if (step == "POST") {
                        int minus_one, m;
                        cin >> minus_one >> m;
                        for (int j = 0; j < m; ++j) {
                            int rid; cin >> rid;
                            if (requests[rid].state != State::FINISHED) {
                                set_state(rid, State::READY_D_PRE);
                            }
                        }
                        double dur; cin >> dur;
                        E_free = true;
                    }
                }
            } else if (type == "XDN") {
                string dir, remote_str, size_str, stage;
                int m;
                cin >> dir >> remote_str >> size_str >> stage >> m;
                if (stage == "PRE") {
                    int rid; cin >> rid;
                    if (dir == "UP") {
                        set_state(rid, State::READY_P_PROC);
                        pending_p_up_transfers--;
                    } else {
                        set_state(rid, State::READY_P_POST);
                    }
                } else if (stage == "DEC") {
                    for(int j = 0; j < m; ++j) {
                        int rid; cin >> rid;
                        if (dir == "UP") {
                            set_state(rid, State::READY_D_PROC);
                        } else {
                            set_state(rid, State::READY_D_POST);
                        }
                    }
                }
            } else if (type == "FIN") {
                int rid; cin >> rid;
                fin_events.push_back(rid);
            }
        }
        
        for (int rid : fin_events) {
            set_state(rid, State::FINISHED);
            active_requests_on_C[requests[rid].remote_id]--;
        }
        
        vector<string> commands;
        
        // Phase 2: Scheduling Heuristics
        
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
                    set_state(rid, State::ASSIGNED);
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
                set_state(best_rid, State::ASSIGNED);
                commands.push_back(cmd.str());
                E_free = false;
            }
        }

        if (E_free) {
            // Priority 3: D PRE (Double-Buffering Grouping Heuristic)
            // Wait to batch D PRE data on E, releasing it EXACTLY when the GPU queue empties.
            bool should_issue_d_pre = false;
            for (int k = 0; k < K; ++k) {
                if (ready_d_pre_count[k] > 0) {
                    bool c_needs_work = C_free[k] || (ready_d_proc_count[k] == 0 && wait_d_up_count[k] == 0);
                    if (c_needs_work || ready_d_pre_count[k] >= best_bs) {
                        should_issue_d_pre = true;
                        break;
                    }
                }
            }

            if (should_issue_d_pre) {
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
                        set_state(rid, State::ASSIGNED);
                    }
                    commands.push_back(cmd.str());
                    E_free = false;
                }
            }
        }

        if (E_free) {
            // Priority 4: P PRE (Strict UP-Link Congestion Control)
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
                // Only send new massive prefill payloads if the UP link is clear of them.
                if (min_load < MAX_ACTIVE_PER_C && pending_p_up_transfers < 1) {
                    requests[best_rid].remote_id = best_c;
                    active_requests_on_C[best_c]++;
                    
                    stringstream cmd;
                    cmd << "E P PRE " << best_c << " " << best_rid;
                    set_state(best_rid, State::ASSIGNED);
                    commands.push_back(cmd.str());
                    E_free = false;
                    pending_p_up_transfers++; 
                }
            }
        }
        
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
                        set_state(rid, State::ASSIGNED);
                    }
                    commands.push_back(cmd.str());
                    C_free[k] = false;
                    continue; 
                }
                
                // Priority 2: P PROC (Dynamic Chunking Preemption)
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
                    int le = num_layers;
                    
                    // If D PROC work is currently flowing through the network towards this GPU,
                    // we down-size the prefill chunk so the GPU becomes free right as the data arrives.
                    bool d_proc_imminent = (imminent_d_proc_count[k] > 0);
                    if (d_proc_imminent && optimal_small_chunk_size < num_layers) {
                        le = min(num_layers, ls + optimal_small_chunk_size);
                    }
                    
                    cmd << "C" << k << " P PROC " << ls << " " << le << " " << k << " " << best_rid;
                    set_state(best_rid, State::ASSIGNED);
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
