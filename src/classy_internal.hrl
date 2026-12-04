%%--------------------------------------------------------------------
%% Copyright (c) 2024, 2026 EMQ Technologies Co., Ltd. All Rights Reserved.
%%
%% Licensed under the Apache License, Version 2.0 (the "License");
%% you may not use this file except in compliance with the License.
%% You may obtain a copy of the License at
%%
%%     http://www.apache.org/licenses/LICENSE-2.0
%%
%% Unless required by applicable law or agreed to in writing, software
%% distributed under the License is distributed on an "AS IS" BASIS,
%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%% See the License for the specific language governing permissions and
%% limitations under the License.
%%--------------------------------------------------------------------
-ifndef(CLASSY_INTERNAL_HRL).
-define(CLASSY_INTERNAL_HRL, true).

-include_lib("snabbkaffe/include/trace.hrl").
-include("classy.hrl").

-define(classy_proto_vsn, 1).

-define(max_hook_prio, 100000).
-define(min_hook_prio, -?max_hook_prio).

-define(on_node_init, on_node_init).
-define(on_prep_stop, on_prep_stop).
-define(on_create_cluster, on_create_cluster).
-define(on_create_site, on_create_site).
-define(on_peer_connection_status_change, on_peer_connection_status_change).
-define(on_membership_change, on_membership_change).
-define(on_pre_join, on_pre_join).
-define(on_post_join, on_post_join).
-define(on_pre_kick, on_pre_kick).
-define(on_kick_decided, on_kick_decided).
-define(on_leave, on_leave).
-define(on_change_run_level, on_change_run_level).
-define(on_pre_autoclean, on_pre_autoclean).
-define(on_pre_autocluster, on_pre_autocluster).
-define(on_enrich_site_info, on_enrich_site_info).
-define(on_hello_custom_data, on_hello_custom_data).
-define(on_peer_liveness_change, on_peer_liveness_change).
-define(on_peer_restart, on_peer_restart).
-define(on_peer_node_change, on_peer_node_change).
-define(on_node_classify, on_node_classify).
-define(on_metadata_change, on_metadata_change).
-define(fallback_get_site, fallback_get_site).
-define(fallback_get_cluster, fallback_get_cluster).
-define(fallback_get_meta, fallback_get_meta).
-define(fallback_get_peer_nodes, fallback_get_peer_nodes).
-define(fallback_hello_custom_data, fallback_hello_custom_data).
-define(extra_sync_targets, extra_sync_targets).

%% Trace events
-define(classy_unknown_event, classy_unknown_event).
-define(classy_abnormal_exit, classy_abnormal_exit).
-define(classy_table_anomaly, classy_table_anomaly).
-define(classy_bad_data, classy_bad_data).
-define(classy_run_level_change_error, classy_run_level_change_error).
-define(classy_hook_failure, classy_hook_failure).
-define(classy_kicked_remotely, classy_kicked_remotely).
-define(classy_boot_worker_crash, classy_boot_worker_crash).
-define(classy_enter_run_level, classy_enter_run_level).
-define(classy_leave_run_level, classy_leave_run_level).

-define(classy_vote_pre_results, classy_vote_pre_results).
-define(classy_vote_coord_stage, classy_vote_coord_stage).
-define(classy_vote_coord_recv, classy_vote_coord_recv).
-define(classy_vote_coord_commit, classy_vote_coord_commit).
-define(classy_vote_coord_post_actions, classy_vote_coord_post_actions).
-define(classy_vote_part_stage, classy_vote_part_stage).
-define(classy_vote_part_perform_action, classy_vote_part_perform_action).
-define(classy_vote_flow_start, classy_vote_flow_start).
-define(classy_vote_part_established, classy_vote_part_established).
-define(classy_vote_part_recv_outcome, classy_vote_part_recv_outcome).
-define(classy_vote_alloc_id, classy_vote_alloc_id).
-define(classy_vote_part_recv, classy_vote_part_recv).
-define(classy_vote_part_send_vote, classy_vote_part_send_vote).
-define(classy_vote_part_flow_complete, classy_vote_part_flow_complete).
-define(classy_vote_coord_early_abort, classy_vote_coord_early_abort).
-define(classy_vote_coord_flow_complete, classy_vote_coord_flow_complete).

-define(classy_backup_coord_started, classy_backup_coord_started).
-define(classy_backup_coord_complete, classy_backup_coord_complete).
-define(classy_backup_coord_aborted, classy_backup_coord_aborted).
-define(classy_backup_table_aborted, classy_backup_table_aborted).

%% Site information:
-define(site_info, classy_site_status_tab).
-record(site_info,
        { isconn
        , isup
        , nrestarts
        , node
        , meta
          %% Time when the the value of isconn last changed:
        , conn_change_time
        , reserved = []
        }).

%%    Number of restarts since creation of the site
-define(default_n_restarts, 0).

-define(pt_node_sets, classy_pt_node_sets).
-define(pt_site_sets, classy_pt_site_sets).

-define(tab_vsn, '__schema_vsn').

-ifndef(TEST).
-define(fold_batch_size, 100).
-else.
-define(fold_batch_size, 1).
-endif.

-define(valid_run_level(LEVEL), (is_integer(LEVEL) andalso LEVEL >= ?classy_rl_stopped andalso LEVEL =< ?classy_rl_ready)).
-define(predefined_run_level(LEVEL), (LEVEL =:= ?classy_rl_stopped orelse
                                      LEVEL =:= ?classy_rl_single orelse
                                      LEVEL =:= ?classy_rl_cluster orelse
                                      LEVEL =:= ?classy_rl_quorum orelse
                                      LEVEL =:= ?classy_rl_ready)).

-define(dict_worker_pid, classy_worker_pid).

-endif.
