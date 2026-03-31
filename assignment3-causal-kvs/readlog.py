import json
import os

path_to_res = "grade_result.json"


os.makedirs("output_logs", exist_ok=True)

with open(path_to_res, "r") as f:
    data = json.load(f)


for test_name, test_info in data["tests"].items():
    print(f"{test_name}: {test_info['score']} / {test_info['available_points']}")
    log = test_info["log"]
    log_path = f"output_logs/{test_name}_log.txt"
    decoded_log = log.encode("utf-8").decode("unicode_escape")
    with open(log_path, "w") as f:
        f.write(decoded_log)

    client_logs = test_info["detailed_logs"]["client_logs"]
    cli_path = f"output_logs/{test_name}_clients"
    os.makedirs(cli_path, exist_ok=True)

    for client_name, log_content in client_logs.items():
        output_path = os.path.join(cli_path, client_name)

        with open(output_path, "w") as f:
            for i, line in enumerate(log_content.splitlines()):
                try:
                    obj = json.loads(line)

                    # Simplify payload: keep only 'value'
                    original_payload = obj.get("payload", {})
                    if "value" in original_payload:
                        obj["payload"] = {"value": original_payload["value"]}
                    else:
                        obj["payload"] = {}

                    try:
                        response = json.loads(obj["response_text"])
                        if isinstance(response, dict) and "value" in response:

                            value_obj = response["value"]
                            obj["response_text"] = {"value": {"value": value_obj if not isinstance(value_obj, dict) else value_obj.get("value")}}

                        else:
                            obj["response_text"] = {}
                    except json.JSONDecodeError as e:
                        print(f"{client_name} Line {i}: response_text JSON error: {e}")
                        obj["response_text"] = {}

                    f.write(json.dumps(obj, indent=2) + "\n\n")

                except json.JSONDecodeError as e:
                    print(f"{client_name} Line {i}: outer JSON error: {e}")