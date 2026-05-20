
export const tipEntityIdMaxLength = 40;
export const orgDisplayNameMaxLength = 30;
export const orgDisplayNameMinLength = 3;
export const addressLineMaxLength = 256;

export const venueNameMaxLength = 30;
export const tipVenueIdMaxLength = 40;
export const minLengthString = 3;

export const CATEGORY_AP = "AP";
export const CATEGORY_SWITCH = "SWITCH";
export const CATEGORY_ALL = "ALL";
export const CUSTOM_MODEL = "THIRD_PARTY_MODEL";
export const REAL_INFRA = "REAL";
export const FAKE_INFRA = "FAKE";
export const ALL_INFRA = "ALL";

export const STATUS_PENDING = "PENDING";
export const STATUS_CONNECTED = "ONLINE";
export const STATUS_DISCONNECTED = "OFFLINE";
export const STATUS_DEMO = "DEMO";
export const STATUS_SHELL = "shell";

/**
 * Infrastructure configuration status broadcast over WebSocket /
 * cloud_infrastructure Kafka topic. Values are part of the public client
 * contract — do not rename without coordinating with consumers.
 */
export const CONFIG_STATUS = {
    QUEUED: 'queued',
    IN_PROGRESS: 'in progress',
    SYNCED: 'synced',
    FAILED: 'failed',
} as const;
export type ConfigStatus = typeof CONFIG_STATUS[keyof typeof CONFIG_STATUS];



export interface event {
    "system": {},
    "payload": {
        "payload": object,
        "serial": any,
        "timestamp": number,
        "type": number
    }
}

export interface disconnectionEvent {
    system: {},
    payload: {
        [category: string]: {
            orgId?: number,
            venueId?: number,
            serialNumber: string,
            timestamp: number,
        }
    }
}

export interface connectionEventData {
    orgId?: number,
    venueId?: number,
    serialNumber: string,
}

export const scriptBody = {
    "serialNumber": "",
    "deferred": false,
    "timeout": 300,
    "type": "shell",
    "script": "",
    "when": 0
}

export const STATUS_MAPPING: any = {
    "CONNECTED": STATUS_CONNECTED,
    "DISCONNECTED": STATUS_DISCONNECTED
}

export const commandMapping:any = {
    "reboot": "REBOOT",
    "blink": "BLINK",
    "reset": "FACTORY_RESET",
    "wifi-scan": "WIFI_SCAN",
    "powercycle": "POWER_CYCLE",
    "cable-diagnostics": "CABLE_DIAGNOSTIC",
}

export const IPERF_RUNNER_SCRIPT = `#!/usr/bin/ucode

'use strict';

import * as fs from 'fs';

const IPERF_CMD = '/usr/bin/iperf3';
const PIDFILE_DIR = '/tmp/iperf_pids';
const DEFAULT_PORT = 5201;
const DEFAULT_INTERVAL = 1;
const DEFAULT_PROTOCOL = 'tcp';
const DEFAULT_CLIENT_DURATION = 30;
const DEFAULT_CLIENT_DELAY = 2;
const DEFAULT_SERVER_DURATION = 60;
const DEFAULT_SERVER_DURATION_OFFSET = 3;
const DEFAULT_OUTPUT_JSON = false;

function log(msg) {
    let timestamp = sprintf("%.3f", time());
    let log_msg = sprintf("[%s] iperf: %s", timestamp, msg);
    system(sprintf('logger "%s"', log_msg));
    warn(log_msg + "\n");
}

function create_pidfile_dir() {
    if (!fs.access(PIDFILE_DIR, 'f')) {
        fs.mkdir(PIDFILE_DIR);
    }
}

function get_pidfile_path(action, port) {
    return sprintf("%s/%s_%d.pid", PIDFILE_DIR, action, port || DEFAULT_PORT);
}

function get_info_file_path(action, port) {
    return sprintf("%s/%s_%d.info", PIDFILE_DIR, action, port || DEFAULT_PORT);
}

function write_pidfile(pid, action, port) {
    let pidfile = get_pidfile_path(action, port);
    let file = fs.open(pidfile, 'w');
    if (file) {
        file.write(sprintf("%d", pid));
        file.close();
        return true;
    }
    return false;
}

function read_pidfile(action, port) {
    let pidfile = get_pidfile_path(action, port);
    if (!fs.access(pidfile, 'f')) {
        return null;
    }

    let file = fs.open(pidfile, 'r');
    if (!file) {
        return null;
    }

    let pid_str = file.read('all');
    file.close();

    return pid_str ? int(trim(pid_str)) : null;
}

function remove_pidfile(action, port) {
    let pidfile = get_pidfile_path(action, port);
    if (fs.access(pidfile, 'f')) {
        fs.unlink(pidfile);
    }
}

function write_process_info(action, port, info) {
    let info_file = get_info_file_path(action, port);
    let file = fs.open(info_file, 'w');
    if (file) {
        file.write(sprintf("%.J\n", info));
        file.close();
        return true;
    }
    return false;
}

function read_process_info(action, port) {
    let info_file = get_info_file_path(action, port);
    if (!fs.access(info_file, 'f')) {
        return null;
    }

    let file = fs.open(info_file, 'r');
    if (!file) {
        return null;
    }

    let content = file.read('all');
    file.close();

    try {
        return json(trim(content));
    } catch (e) {
        return null;
    }
}

function remove_process_info(action, port) {
    let info_file = get_info_file_path(action, port);
    if (fs.access(info_file, 'f')) {
        fs.unlink(info_file);
    }
}

function is_process_running(pid) {
    if (!pid) return false;

    let cmd = sprintf("kill -0 %d 2>/dev/null", pid);
    let ret = system(cmd);
    return ret == 0;
}

function kill_process(pid, force) {
    if (!pid) return false;

    let signal = force ? "KILL" : "TERM";
    let cmd = sprintf("kill -%s %d 2>/dev/null", signal, pid);
    let ret = system(cmd);
    return ret == 0;
}

function validate_common_params(params) {
    let errors = [];

    if (!params.action) {
        push(errors, "Missing required parameter: action");
    } else if (!match(params.action, /^(run_client|run_server|status|stop)$/)) {
        push(errors, "Invalid action. Must be: run_client, run_server, status, or stop");
    }

    if (params.port && (type(params.port) != "int" || params.port < 1 || params.port > 65535)) {
        push(errors, "Invalid port. Must be integer between 1-65535");
    }

    if (params.interval && (type(params.interval) != "int" || params.interval < 1)) {
        push(errors, "Invalid interval. Must be positive integer");
    }

    if (params.protocol && !match(params.protocol, /^(tcp|udp)$/i)) {
        push(errors, "Invalid protocol. Must be 'tcp' or 'udp'");
    }

    if (params.duration && (type(params.duration) != "int" || params.duration < 1)) {
        push(errors, "Invalid duration. Must be positive integer");
    }

    // Validate json_output parameter
    if (params.json_output !== null && params.json_output !== undefined && type(params.json_output) != "bool") {
        push(errors, "Invalid json_output parameter. Must be boolean");
    }

    // Sync-only mode validation
    if (params.mode && params.mode != "sync") {
        push(errors, "Only sync mode supported. Use iperf-async.uc for async mode");
    }

    // No events supported in sync-only version
    if (params.event_name) {
        push(errors, "Events not supported in sync mode. Use iperf-async.uc for event support");
    }

    return errors;
}

function validate_client_params(params) {
    let errors = validate_common_params(params);

    if (!params.server_ip) {
        push(errors, "Missing required parameter for client: server_ip");
    } else {
        let ip_parts = split(params.server_ip, ".");
        if (length(ip_parts) != 4) {
            push(errors, "Invalid server_ip format. Must be valid IPv4 address (4 octets)");
        } else {
            let valid_ip = true;
            for (let i = 0; i < 4; i++) {
                let part = ip_parts[i];
                let octet = int(part);
                // Check if conversion succeeded and value is in range
                if (octet < 0 || octet > 255 || length(part) == 0 ||
                    (octet == 0 && part != "0") ||
                    (part != sprintf("%d", octet))) {
                    valid_ip = false;
                    break;
                }
            }
            if (!valid_ip) {
                push(errors, "Invalid server_ip format. Each octet must be 0-255");
            }
        }
    }

    if (params.bandwidth) {
        let bw = params.bandwidth;
        if (length(bw) < 1) {
            push(errors, "Invalid bandwidth format. Cannot be empty");
        } else {
            let last_char = substr(bw, -1);
            let has_valid_suffix = (last_char == "K" || last_char == "M" || last_char == "G" ||
                                   last_char == "k" || last_char == "m" || last_char == "g");
            let number_part = has_valid_suffix ? substr(bw, 0, length(bw) - 1) : bw;

            if (int(number_part) <= 0) {
                push(errors, "Invalid bandwidth format. Must be a positive number with optional K/M/G suffix");
            }
        }
    }

    if (params.window && !match(params.window, /^\d+[KMG]?$/)) {
        push(errors, "Invalid window size format. Use format like: 512K, 1M");
    }

    if (params.parallel && (type(params.parallel) != "int" || params.parallel < 1 || params.parallel > 128)) {
        push(errors, "Invalid parallel streams. Must be integer between 1-128");
    }

    if (params.reverse && type(params.reverse) != "bool") {
        push(errors, "Invalid reverse parameter. Must be boolean");
    }

    if (params.tos && !match(params.tos, /^0x[0-9A-Fa-f]{1,2}$/)) {
        push(errors, "Invalid TOS format. Use hex format like: 0xB8");
    }

    return errors;
}

function validate_server_params(params) {
    let errors = validate_common_params(params);

    // Server does not support UDP mode
    if (params.protocol && lc(params.protocol) == "udp") {
        push(errors, "UDP protocol not supported for server mode");
    }

    return errors;
}

function build_iperf_command(params) {
    let cmd = [IPERF_CMD];
    let port = params?.port ? params.port : DEFAULT_PORT;
    let protocol = lc(params?.protocol ? params.protocol : DEFAULT_PROTOCOL);
    let json_output = params?.json_output != null ? params?.json_output : DEFAULT_OUTPUT_JSON;

    if (params.action == "run_server") {
        push(cmd, "-s");
        push(cmd, "-p", sprintf("%d", port));
        push(cmd, "-i", sprintf("%d", params.interval || DEFAULT_INTERVAL));
        push(cmd, "-1"); // Exit after single client connection
        if (json_output) {
            push(cmd, "-J"); // JSON output
        }
    } else if (params.action == "run_client") {
        push(cmd, "-c", params.server_ip);
        push(cmd, "-p", sprintf("%d", port));
        push(cmd, "-t", sprintf("%d", params.duration || DEFAULT_CLIENT_DURATION));
        push(cmd, "-i", sprintf("%d", params.interval || DEFAULT_INTERVAL));
        if (json_output) {
            push(cmd, "-J"); // JSON output
        }

        if (protocol == "udp") {
            push(cmd, "-u");
	}

        if (params.bandwidth) {
            push(cmd, "-b", params.bandwidth);
        }

        if (params.window) {
            push(cmd, "-w", params.window);
        }

        if (params.parallel && params.parallel > 1) {
            push(cmd, "-P", sprintf("%d", params.parallel));
        }

        if (params.reverse) {
            push(cmd, "-R");
        }

        if (params.tos) {
            push(cmd, "-S", params.tos);
        }
    }

    return join(" ", cmd);
}

function parse_iperf_json_output(output) {
    if (!output || length(trim(output)) == 0) {
        return null;
    }

    let out;
    try {
        out = json(output);
    } catch (e) {
        log(sprintf("Failed to parse iperf JSON output: %s", e));
        return null;
    }
    return out;
}

function get_firewall_rule_name(port) {
    return sprintf("Allow-iperf-%d", port);
}

function add_firewall_rule(port) {
    let rule_name = get_firewall_rule_name(port);

    // Check if rule already exists
    let check_cmd = sprintf("uci show firewall | grep name | grep '%s' 2>/dev/null", rule_name);
    let ret = system(check_cmd + " >/dev/null 2>&1");

    if (ret == 0) {
        log(sprintf("Firewall rule for port %d already exists", port));
        return true;
    }

    // Add firewall rule
    let cmd = sprintf(
        "uci add firewall rule > /dev/null && " +
        "uci set firewall.@rule[-1].name='%s' && " +
        "uci set firewall.@rule[-1].src='up0v0' && " +
        "uci set firewall.@rule[-1].proto='tcp udp' && " +
        "uci set firewall.@rule[-1].dest_port='%d' && " +
        "uci set firewall.@rule[-1].target='ACCEPT' && " +
        "uci commit firewall && " +
        "/etc/init.d/firewall reload >/dev/null 2>&1",
        rule_name, port
    );

    log(sprintf("Adding firewall rule for port %d", port));
    ret = system(cmd);

    if (ret == 0) {
        log(sprintf("Firewall rule added successfully for port %d", port));
        return true;
    } else {
        log(sprintf("Failed to add firewall rule for port %d", port));
        return false;
    }
}

function remove_firewall_rule(port) {
    let rule_name = get_firewall_rule_name(port);

    // Find and remove the rule
    let find_cmd = sprintf("uci show firewall 2>/dev/null | grep name | grep '%s' | cut -d'.' -f1-2", rule_name);
    let pipe = fs.popen(find_cmd, "r");
    if (!pipe) {
        return false;
    }

    let rule_id = trim(pipe.read("all"));
    pipe.close();

    if (!rule_id || length(rule_id) == 0) {
        log(sprintf("No firewall rule found for port %d", port));
        return true; // Not an error if rule doesn't exist
    }

    let cmd = sprintf(
        "uci delete %s && " +
        "uci commit firewall && " +
        "/etc/init.d/firewall reload >/dev/null 2>&1",
        rule_id
    );

    log(sprintf("Removing firewall rule for port %d", port));
    let ret = system(cmd);

    if (ret == 0) {
        log(sprintf("Firewall rule removed successfully for port %d", port));
        return true;
    } else {
        log(sprintf("Failed to remove firewall rule for port %d", port));
        return false;
    }
}

function wait_for_process_completion(params, pid, output_file, port) {
    log(sprintf("Waiting for process %d to complete (sync mode)", pid));

    let start_time = time();
    let timeout_reached = false;

    // For server with duration, calculate timeout
    let max_wait_time = null;
    if (params.action == "run_server") {
        max_wait_time = params.duration ? params.duration : DEFAULT_SERVER_DURATION;
        max_wait_time += DEFAULT_SERVER_DURATION_OFFSET + DEFAULT_CLIENT_DELAY;
        log(sprintf("Server will be stopped after %d seconds", max_wait_time));
    }

    // Wait for process completion or timeout
    while (is_process_running(pid)) {
        if (max_wait_time && (time() - start_time) >= max_wait_time) {
            log(sprintf("Server duration timeout reached, stopping process %d", pid));
            kill_process(pid, false); // Graceful stop

            // Wait a bit for graceful shutdown
            for (let i = 0; i < 30; i++) {
                if (!is_process_running(pid)) {
                    break;
                }
                sleep(100); // 100ms
            }

            // Force kill if still running
            if (is_process_running(pid)) {
                log(sprintf("Force killing process %d", pid));
                kill_process(pid, true);
            }

            timeout_reached = true;
            break;
        }
        sleep(100); // 100ms
    }

    // Read output
    let output = "";
    if (fs.access(output_file, 'f')) {
        let file = fs.open(output_file, 'r');
        if (file) {
            output = file.read('all');
            file.close();
        }
    }

    // Cleanup
    remove_pidfile(params.action, port);
    remove_process_info(params.action, port);
    if (fs.access(output_file, 'f')) {
        fs.unlink(output_file);
    }

    if (params.action == "run_server") {
        remove_firewall_rule(port);
    }

    // Parse and return structured output if it's JSON
    let parsed_output = parse_iperf_json_output(output);

    let completion_message;
    if (timeout_reached) {
        completion_message = sprintf("iperf %s completed on port %d (stopped by duration timeout)", params.action, port);
    } else {
        completion_message = sprintf("iperf %s completed on port %d", params.action, port);
    }

    let json_output = params?.json_output != null ? params.json_output : DEFAULT_OUTPUT_JSON;
    output = json_output ? parsed_output : output;
    return {
        success: true,
        message: completion_message,
        output: output,
        port: port,
        timeout_reached: timeout_reached
    };
}

function start_iperf_process(params) {
    let port = params.port || DEFAULT_PORT;
    let existing_pid = read_pidfile(params.action, port);

    if (existing_pid && is_process_running(existing_pid)) {
        return {
            success: false,
            message: sprintf("iperf %s already running on port %d (PID: %d)",
                           params.action, port, existing_pid)
        };
    }

    if (params.action == "run_server") {
        if (!add_firewall_rule(port)) {
            log(sprintf("Warning: Failed to add firewall rule for port %d", port));
	}
    }

    let cmd = build_iperf_command(params);
    log(sprintf("Starting iperf: %s", cmd));

    // Create output file for process
    let output_file = sprintf("/tmp/iperf_%s_%d.out", params.action, port);
    let full_cmd = sprintf("%s > %s 2>&1 & echo $!", cmd, output_file);

    let pipe = fs.popen(full_cmd, "r");
    if (!pipe) {
        return {
            success: false,
            message: "Failed to start iperf process"
        };
    }

    let pid_str = pipe.read("all");
    let ret = pipe.close();

    if (ret != 0 || !pid_str) {
        return {
            success: false,
            message: "Failed to get iperf process PID"
        };
    }

    let pid = int(trim(pid_str));

    if (!write_pidfile(pid, params.action, port)) {
        log(sprintf("Warning: Failed to write pidfile for PID %d", pid));
    }

    // Store process info in file
    let process_info = {
        pid: pid,
        params: params,
        output_file: output_file,
        start_time: time(),
        action: params.action,
        port: port
    };

    if (!write_process_info(params.action, port, process_info)) {
        log(sprintf("Warning: Failed to write process info for PID %d", pid));
    }

    // Sync mode - wait for completion and return output
    return wait_for_process_completion(params, pid, output_file, port);
}

function stop_iperf_process(params) {
    let port = params.port || DEFAULT_PORT;
    let action = params.stop_action || "run_server"; // Default to server if not specified

    let pid = read_pidfile(action, port);
    if (!pid) {
        return {
            success: false,
            message: sprintf("No iperf %s process found on port %d", action, port)
        };
    }

    if (!is_process_running(pid)) {
        remove_pidfile(action, port);
        remove_process_info(action, port);
        return {
            success: false,
            message: sprintf("iperf %s process (PID: %d) on port %d is not running", action, pid, port)
        };
    }

    log(sprintf("Stopping iperf %s process (PID: %d) on port %d", action, pid, port));

    // Try graceful termination first
    if (kill_process(pid, false)) {
        // Wait a bit for graceful shutdown
        for (let i = 0; i < 30; i++) {
            if (!is_process_running(pid)) {
                break;
            }
            sleep(100); // 100ms
        }

        // Force kill if still running
        if (is_process_running(pid)) {
            log(sprintf("Force killing iperf process (PID: %d)", pid));
            kill_process(pid, true);
        }
    }

    // Cleanup
    remove_pidfile(action, port);
    remove_process_info(action, port);

    // Remove output file if exists
    let process_info = read_process_info(action, port);
    if (process_info && process_info.output_file && fs.access(process_info.output_file, 'f')) {
        fs.unlink(process_info.output_file);
    }

    return {
        success: true,
        message: sprintf("iperf %s process stopped on port %d", action, port),
        port: port
    };
}

function get_iperf_status(params) {
    let statuses = [];

    if (params.port) {
        // Check specific port
        let port = params.port;
        for (let action in ["run_server", "run_client"]) {
            let pid = read_pidfile(action, port);
            if (pid) {
                let running = is_process_running(pid);
                let process_info = read_process_info(action, port);

                push(statuses, {
                    action: action,
                    port: port,
                    pid: pid,
                    running: running,
                    start_time: process_info ? process_info.start_time : null,
                    params: process_info ? process_info.params : null
                });

                if (!running) {
                    // Clean up stale files
                    remove_pidfile(action, port);
                    remove_process_info(action, port);
                }
            }
        }
    } else {
        // Check all processes by scanning PID directory
        if (fs.access(PIDFILE_DIR, 'f')) {
            let pid_files = fs.glob(sprintf("%s/*.pid", PIDFILE_DIR));
            for (let pidfile in pid_files) {
                let basename = match(pidfile, /([^\/]+)\.pid$/);
                if (!basename) continue;

                let parts = split(basename[1], "_");
                if (length(parts) < 3) continue;

                let action = sprintf("%s_%s", parts[0], parts[1]);
                let port = int(parts[2]);
                let pid = read_pidfile(action, port);

                if (pid) {
                    let running = is_process_running(pid);
                    let process_info = read_process_info(action, port);

                    push(statuses, {
                        action: action,
                        port: port,
                        pid: pid,
                        running: running,
                        start_time: process_info ? process_info.start_time : null,
                        params: process_info ? process_info.params : null
                    });

                    if (!running) {
                        // Clean up dead process files
                        remove_pidfile(action, port);
                        remove_process_info(action, port);
                    }
                }
            }
        }
    }

    return {
        success: true,
        processes: statuses,
        timestamp: time()
    };
}

function handle_iperf_request(params) {
    create_pidfile_dir();

    if (!params || type(params) != "object") {
        return {
            success: false,
            message: "Invalid parameters. Expected JSON object"
        };
    }

    switch (params.action) {
        case "run_server":
            let server_errors = validate_server_params(params);
            if (length(server_errors) > 0) {
                return {
                    success: false,
                    message: "Validation errors",
                    errors: server_errors
                };
            }
            return start_iperf_process(params);

        case "run_client":
            let client_errors = validate_client_params(params);
            if (length(client_errors) > 0) {
                return {
                    success: false,
                    message: "Validation errors",
                    errors: client_errors
                };
            }
            sleep(DEFAULT_CLIENT_DELAY * 1000);
            return start_iperf_process(params);

        case "stop":
            let stop_errors = validate_common_params(params);
            if (length(stop_errors) > 0) {
                return {
                    success: false,
                    message: "Validation errors",
                    errors: stop_errors
                };
            }
            return stop_iperf_process(params);

        case "status":
            return get_iperf_status(params);

        default:
            return {
                success: false,
                message: "Unknown action: " + params.action
            };
    }
}

// Main execution
function main() {

    let params = __IPERF_PARAMS__;

    let result = handle_iperf_request(params);
    printf("%s\n", result);

    return result.success ? 0 : 1;
}

exit(main());`

