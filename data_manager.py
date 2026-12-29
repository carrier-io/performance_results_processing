import datetime
import json
import operator
from math import floor, ceil

import requests
import csv
from influxdb import InfluxDBClient

from utils import build_api_url


def _safe_int_from_csv(val, default=0):
    """Convert a CSV string to int.

    Returns *default* (0) for values that R writes when an aggregate over an
    all-NaN group is computed with na.rm=TRUE:
      - "NA"   — R writes this for as.integer(NaN) and for NA results
      - "NaN"  — alternative non-finite representation
      - "Inf"  — R writes this for min() on an all-NaN group
      - "-Inf" — R writes this for max() on an all-NaN group
      - ""     — empty cell

    Also returns *default* for any other value that cannot be coerced, rather
    than raising an exception and crashing the post-processing pipeline.
    """
    s = str(val).strip()
    if s in ("NA", "NaN", "Inf", "-Inf", ""):
        return default
    try:
        return int(float(s))
    except (ValueError, OverflowError):
        return default


def _safe_float_from_csv(val, default=0.0):
    """Convert a CSV string to float.

    Mirrors *_safe_int_from_csv*: returns *default* instead of raising for
    non-finite or missing R values ("NA", "Inf", "-Inf", "NaN", "").
    """
    s = str(val).strip()
    if s in ("NA", "NaN", "Inf", "-Inf", ""):
        return default
    try:
        return float(s)
    except (ValueError, OverflowError):
        return default

DELETE_TEST_DATA = "delete from {} where build_id='{}'"
DELETE_USERS_DATA = "delete from \"users\" where build_id='{}'"
SELECT_LAST_BUILD_DATA = "select * from api_comparison where build_id=\'{}\'"
SELECT_HEALTH_CPU = '''
    SELECT 
        mean(\"usage_system\") as "system",
        mean(\"usage_user\") as "user",
        mean(\"usage_softirq\") as "softirq",
        mean(\"usage_iowait\") as "iowait"
    FROM \"cpu\" 
    WHERE build_id='{}'
    AND cpu='cpu-total' 
    AND time>='{}'
    AND time<='{}'
    GROUP BY time({}), host
        '''
SELECT_HEALTH_MEMORY = '''
    SELECT 
        HeapMemoryUsage.used as "heap memory", 
        NonHeapMemoryUsage.used as "non-heap memory"
    FROM "java_memory" 
    WHERE "build_id" = '{}'
    AND time >= '{}'
    AND time <= '{}'
    GROUP BY host
'''
SELECT_HEALTH_LOAD = '''
    SELECT 
        mean(load1) as "load1",
        mean(load5) as "load5",
        mean(load15) as "load15"
    FROM "system" 
    WHERE "build_id" = '{}'
    AND time >= '{}'
    AND time <= '{}'
    GROUP BY time({}), host
'''
COMPARISON_RULES = {"gte": "ge", "lte": "le", "gt": "gt", "lt": "lt", "eq": "eq"}


class DataManager():
    def __init__(self, args, s3_config, logger):
        self.args = args
        self.base_url = args['base_url']
        self.token = args["token"]
        self.build_id = args['build_id']
        self.project_id = args['project_id']
        self.start_time = datetime.datetime.fromisoformat(args['start_time']).isoformat(timespec='seconds') + 'Z'
        self.end_time = datetime.datetime.fromisoformat(args['end_time']).isoformat(timespec='seconds') + 'Z'
        self.last_build_data = None
        self.s3_config = s3_config
        self.headers = {'Authorization': f'bearer {args["token"]}'} if args["token"] else {}
        self.logger = logger
        self.client = self._get_client()

    def _get_client(self):
        return InfluxDBClient(host=self.args["influxdb_host"],
                              port=self.args['influxdb_port'],
                              username=self.args['influxdb_user'],
                              password=self.args['influxdb_password'])

    def delete_test_data(self):
        self.client.switch_database(self.args['influxdb_database'])
        self.client.query(DELETE_TEST_DATA.format(self.args["name"], self.build_id))
        self.client.query(DELETE_USERS_DATA.format(self.args["build_id"]))
        self.logger.info("Test data were deleted")

    @staticmethod
    def get_args(json_path: str = '/tmp/args.json') -> dict:
        return json.load(open(json_path, "r"))

    @staticmethod
    def get_response_times():
        with open("/tmp/response_times.csv", "r") as f:
            lines = f.readlines()
            headers = lines[0].split(",")
            values = lines[1].split(",")
            response_times = {}
            for i in range(len(headers)):
                response_times[headers[i].replace("\n", "")] = _safe_int_from_csv(values[i])
            return response_times

    @staticmethod
    def get_comparison_data(path="/tmp/comparison.csv"):
        """Read the per-request summary written by results_processor.R.

        Every row must have exactly as many fields as the header.  A row with a
        different number of fields means a free-text column (request_name) was
        written with a comma or line break and the columns are shifted - raising here gives
        a clear message instead of a misleading ``int()`` failure further down.
        """
        comparison_data = []
        with open(path, "r", newline="") as f:
            csv_reader = csv.DictReader(f)
            for row in csv_reader:
                if None in row or any(value is None for value in row.values()):
                    raise ValueError(
                        "Malformed comparison CSV %s at line %d: expected %d columns, "
                        "got %d (request_name=%r). Request names are "
                        "expected to be free of commas and line breaks "
                        "(results_collector.sanitize_csv_field)." % (
                            path, csv_reader.line_num, len(csv_reader.fieldnames or []),
                            sum(1 for k, v in row.items() if k is not None and v is not None)
                            + len(row.get(None) or []),
                            row.get("request_name")))
                comparison_data.append(row)
        return comparison_data

    def get_baseline(self):
        baseline_url = f"{self.base_url}/api/v1/backend_performance/baseline/{self.project_id}?" \
                       f"test_name={self.args['name']}&env={self.args['environment']}"
        res = requests.get(baseline_url, verify=False, headers={**self.headers, 'Content-type': 'application/json'}).json()
        return res["baseline"]

    def upload_test_results(self, filename: str):
        bucket = self.args['name'].replace("_", "").lower()
        import gzip
        import shutil
        with open(filename, 'rb') as f_in:
            with gzip.open(f"{filename}.gz", 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)

        api_url = build_api_url('artifacts', 'artifacts', trailing_slash=True)
        try:
            requests.post(
                f'{self.base_url}{api_url}{self.project_id}/{bucket}',
                params=self.s3_config,
                headers={'Authorization': f'Bearer {self.token}'},
                files={'file': open(f'{filename}.gz', 'rb')},
                verify=False,
                allow_redirects=True,
            )
        except Exception as e:
            self.logger.error(e)

    def send_summary_table_data(self, response_times, comparison_data, timestamp):
        points = []
        total_requests = 0
        for req in comparison_data:
            if req['method'] != "TRANSACTION":
                total_requests += _safe_int_from_csv(req["total"])
            influx_record = {
                "measurement": "api_comparison",
                "tags": {
                    "simulation": self.args['name'],
                    "env": self.args['environment'],
                    "users": self.args["users"],
                    "test_type": self.args['type'],
                    "build_id": self.build_id,
                    "request_name": req['request_name'],
                    "method": req['method'],
                    "duration": self.args['duration']
                },
                "time": datetime.datetime.utcfromtimestamp(timestamp).strftime('%Y-%m-%dT%H:%M:%SZ'),
                "fields": {
                    "throughput": round(_safe_float_from_csv(req["total"]) / float(self.args['duration']), 3) if float(self.args['duration']) != 0 else 0.0,
                    "total": _safe_int_from_csv(req["total"]),
                    "ok": _safe_int_from_csv(req["ok"]),
                    "ko": _safe_int_from_csv(req["ko"]),
                    "1xx": _safe_int_from_csv(req["1xx"]),
                    "2xx": _safe_int_from_csv(req["2xx"]),
                    "3xx": _safe_int_from_csv(req["3xx"]),
                    "4xx": _safe_int_from_csv(req["4xx"]),
                    "5xx": _safe_int_from_csv(req["5xx"]),
                    "NaN": _safe_int_from_csv(req["NaN"]),
                    "min": _safe_float_from_csv(req["min"]),
                    "max": _safe_float_from_csv(req["max"]),
                    "mean": round(_safe_float_from_csv(req["mean"]), 2),
                    "pct50": _safe_int_from_csv(req["pct50"]),
                    "pct75": _safe_int_from_csv(req["pct75"]),
                    "pct90": _safe_int_from_csv(req["pct90"]),
                    "pct95": _safe_int_from_csv(req["pct95"]),
                    "pct99": _safe_int_from_csv(req["pct99"]),
                }
            }
            points.append(influx_record)

        # Summary: HTTP requests only (TRANSACTION rows excluded), consistent with total_requests
        http_points = [point for point in points if point['tags']['method'] != "TRANSACTION"]
        error_count = sum(point['fields']['ko'] for point in http_points)
        points.append({"measurement": "api_comparison", "tags": {"simulation": self.args['name'],
                                                                 "env": self.args['environment'],
                                                                 "users": self.args["users"],
                                                                 "test_type": self.args['type'],
                                                                 "duration": self.args['duration'],
                                                                 "build_id": self.build_id,
                                                                 "request_name": "All",
                                                                 "method": "All"
                                                                 },
                       "time": datetime.datetime.fromtimestamp(timestamp).strftime('%Y-%m-%dT%H:%M:%SZ'),
                       "fields": {
                           "throughput": round(float(total_requests) / float(self.args['duration']), 3) if float(self.args['duration']) != 0 else 0.0,
                           "total": int(total_requests),
                           "ok": sum(point['fields']['ok'] for point in http_points),
                           "ko": error_count,
                           "1xx": sum(point['fields']['1xx'] for point in http_points),
                           "2xx": sum(point['fields']['2xx'] for point in http_points),
                           "3xx": sum(point['fields']['3xx'] for point in http_points),
                           "4xx": sum(point['fields']['4xx'] for point in http_points),
                           "5xx": sum(point['fields']['5xx'] for point in http_points),
                           "NaN": sum(point['fields']['NaN'] for point in http_points),
                           "min": float(response_times["min"]),
                           "max": float(response_times["max"]),
                           "mean": float(response_times["mean"]),
                           "pct50": response_times["pct50"],
                           "pct75": response_times["pct75"],
                           "pct90": response_times["pct90"],
                           "pct95": response_times["pct95"],
                           "pct99": response_times["pct99"]}})
        self.client.switch_database(self.args['influxdb_comparison'])
        try:
            self.client.write_points(points)
        except Exception as e:
            self.logger.error(e)
            self.logger.error(f'Failed connection to {self.args["influxdb_host"]}, database - comparison')

        # Send comparison data to minio
        fields = ['time', '1xx', '2xx', '3xx', '4xx', '5xx', 'NaN', 'build_id', 'duration',
                  'env', 'ko', 'max', 'mean', 'method', 'min', 'ok', 'pct50', 'pct75', 'pct90',
                  'pct95', 'pct99', 'request_name', 'simulation', 'test_type', 'throughput', 'total', 'users']

        res = list(self.client.query(SELECT_LAST_BUILD_DATA.format(self.build_id)).get_points())
        with open(f"/tmp/summary_table_{self.build_id}.csv", "w", newline='') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fields)
            writer.writeheader()
            for line in res:
                writer.writerow(line)
        self.upload_test_results(f"/tmp/summary_table_{self.build_id}.csv")
        return res, error_count

    def send_engine_health_cpu(self):
        fields = "time,system,user,softirq,iowait,host"
        self.client.switch_database(self.args['influxdb_telegraf'])
        for each in ["1s", "5s", "30s", "1m", "5m", "10m"]:
            q = SELECT_HEALTH_CPU.format(self.build_id, self.start_time, self.end_time, each)
            if self.args.get('debug'):
                self.logger.info(f'Querying influx: {q}')
            _results = self.client.query(q)
            with open(f"/tmp/health_cpu_{self.build_id}_{each}.csv", "w", newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fields.split(','))
                writer.writeheader()
                for (_, groups), series in _results.items():
                    for line in series:
                        writer.writerow({**line, **groups})
            self.upload_test_results(f"/tmp/health_cpu_{self.build_id}_{each}.csv")
        self.client.switch_database(self.args['influxdb_database'])
        self.logger.info("engine_health_cpu: done")

    def send_engine_health_memory(self):
        fields = "time,heap memory,non-heap memory,host"
        self.client.switch_database(self.args['influxdb_telegraf'])
        q = SELECT_HEALTH_MEMORY.format(self.build_id, self.start_time, self.end_time)
        if self.args.get('debug'):
            self.logger.info(f'Querying influx: {q}')
        _results = self.client.query(q)
        with open(f"/tmp/health_memory_{self.build_id}.csv", "w", newline='') as f:
            writer = csv.DictWriter(f, fieldnames=fields.split(','))
            writer.writeheader()
            for (_, groups), series in _results.items():
                for line in series:
                    writer.writerow({**line, **groups})
        self.upload_test_results(f"/tmp/health_memory_{self.build_id}.csv")
        self.client.switch_database(self.args['influxdb_database'])
        self.logger.info("engine_health_memory: done")

    def send_engine_health_load(self):
        fields = "time,load1,load5,load15,host"
        self.client.switch_database(self.args['influxdb_telegraf'])
        for each in ["1s", "5s", "30s", "1m", "5m", "10m"]:
            q = SELECT_HEALTH_LOAD.format(self.build_id, self.start_time, self.end_time, each)
            if self.args.get('debug'):
                self.logger.info(f'Querying influx: {q}')
            _results = self.client.query(q)
            with open(f"/tmp/health_load_{self.build_id}_{each}.csv", "w", newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fields.split(','))
                writer.writeheader()
                for (_, groups), series in _results.items():
                    for line in series:
                        writer.writerow({**line, **groups})
            self.upload_test_results(f"/tmp/health_load_{self.build_id}_{each}.csv")
        self.client.switch_database(self.args['influxdb_database'])
        self.logger.info("engine_health_load: done")

    def send_loki_errors(self):
        url = f"{self.args['loki_host']}:{self.args['loki_port']}/loki/api/v1/query_range"
        # Remove the 'Z' to parse it back into a datetime object
        end_time_without_z = self.end_time[:-1]
        end_time_dt = datetime.datetime.fromisoformat(end_time_without_z)

        # Add 2 minutes using timedelta
        end_time_dt_plus_5_minutes = end_time_dt + datetime.timedelta(minutes=5)

        # Convert back to ISO format with 'Z'
        end_time_plus_5_minutes = end_time_dt_plus_5_minutes.isoformat(timespec='seconds') + 'Z'
        data = {
            "direction": "BACKWARD",
            "limit": 5000,
            "query": '{filename="/tmp/' + self.args['name'] + '.log"}',
            "start": self.start_time,
            "end": end_time_plus_5_minutes
        }
        results = requests.get(url, params=data, verify=False, headers={"Content-Type": "application/json"}).json()
        t_format = "%Y-%m-%dT%H:%M:%SZ"
        fields = ['time',
                  'Error key',
                  'Request name',
                  'Method',
                  'Response code',
                  'URL',
                  'Error message',
                  'Request params',
                  'Headers',
                  'Request body',
                  'Response body'
                  ]

        csv_name = f'errors_{self.build_id}.csv'
        csv_path = f"/tmp/{csv_name}"
        self.logger.info(f'Got loki errors: {len(results["data"]["result"])}')
        with open(csv_path, "w", newline='') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fields)
            writer.writeheader()
            for result in results["data"]["result"]:
                for line in result['values']:
                    issue = {'time': datetime.datetime.fromtimestamp(int(line[0]) / 1000000000).strftime(t_format)}
                    values = line[1].strip().split("\t")
                    for value in values:
                        if ": " in value:
                            k, v = value.split(": ", 1)
                            if k in fields:
                                issue[k] = v
                    if 'Error key' in issue.keys():
                        writer.writerow(issue)
        self.logger.info('.csv done; uploading')
        self.upload_test_results(csv_path)

    def compare_with_thresholds(self, test, test_data, quality_gate_config, add_green=False):
        compare_with_thresholds = []
        total_checked = 0
        total_violated = 0
        headers = {'Authorization': f'bearer {self.token}'}
        thresholds_url = f"{self.base_url}/api/v1/backend_performance/thresholds/{self.project_id}?" \
                         f"test={self.args['name']}&env={self.args['environment']}&order=asc"
        _thresholds = requests.get(thresholds_url, verify=False, headers={**headers, 'Content-type': 'application/json'}).json()

        def compile_violation(request, th, total_checked, total_violated, compare_with_thresholds,
                              quality_gate_config, add_green=False):
            color, metric = self._compare_request_and_threhold(request, th, quality_gate_config, is_summary=False)
            if color:
                total_checked += 1
                if add_green or color == "red":
                    compare_with_thresholds.append({
                        "request_name": request['request_name'],
                        "target": th['target'],
                        "aggregation": th["aggregation"],
                        "metric": metric,
                        "threshold": color,
                        "value": th["value"]
                    })
                if color == "red":
                    total_violated += 1
            return total_checked, total_violated, compare_with_thresholds

        def compile_globals(request, th, compare_with_globaly_applicable, quality_gate_config):
            color, metric = self._compare_request_and_threhold(request, th, quality_gate_config, is_summary=True)
            if color == "red":
                compare_with_globaly_applicable.append({
                    "type": "SLA",
                    "status": "Failed",
                    "message": f"{th['target']} for current test exceeded SLA value - {th['value']}%"
                })
            return compare_with_globaly_applicable

        globaly_applicable: list = list(filter(lambda _th: _th['scope'] == 'all', _thresholds))
        every_applicable: list = list(filter(lambda _th: _th['scope'] == 'every', _thresholds))
        individual: list = list(filter(lambda _th: _th['scope'] != 'every' and _th['scope'] != 'all', _thresholds))
        individual_dict: dict = dict()
        for each in individual:
            if each['scope'] not in individual_dict:
                individual_dict[each['scope']] = []
            individual_dict[each['scope']].append(each)
        for request in test:
            thresholds = []
            targets = []
            if request['request_name'] in individual_dict:
                for ind in individual_dict[request['request_name']]:
                    targets.append(ind['target'])
                thresholds.extend(individual_dict[request['request_name']])
            for th in every_applicable:
                if th['target'] not in targets:
                    thresholds.append(th)
            for th in thresholds:
                total_checked, total_violated, compare_with_thresholds = compile_violation(
                    request, th, total_checked, total_violated, compare_with_thresholds, quality_gate_config, add_green)
        compare_with_globaly_applicable = []
        if globaly_applicable:
            for th in globaly_applicable:
                compare_with_globaly_applicable = compile_globals(test_data, th, compare_with_globaly_applicable,
                                                                  quality_gate_config)
        violated = 0
        if total_checked:
            violated = round(float(total_violated / total_checked) * 100, 2)
        return total_checked, violated, compare_with_thresholds, compare_with_globaly_applicable

    @staticmethod
    def _compare_request_and_threhold(request, threshold, quality_gate_config, is_summary=True):
        # comparison_method = getattr(operator, COMPARISON_RULES[threshold['comparison']])
        # if threshold['target'] == 'response_time':
        #     metric = request[threshold['aggregation']] if threshold['aggregation'] != "avg" else request["mean"]
        # elif threshold['target'] == 'throughput':
        #     metric = request['throughput']
        # else:  # Will be in case error_rate is set as target
        #     metric = round(float(request['ko'] / request['total']) * 100, 2)
        # if comparison_method(metric, threshold['value']):
        #     return "red", metric
        # return "green", metric

        if is_summary:
            quality_gate = quality_gate_config.get("settings", {}).get("summary_results", {})
        else:
            quality_gate = quality_gate_config.get("settings", {}).get("per_request_results", {})
        comparison_method = getattr(operator, COMPARISON_RULES[threshold['comparison']])

        if quality_gate.get("check_response_time") and threshold['target'] == 'response_time':
            metric = request[threshold['aggregation']] if threshold['aggregation'] != "avg" else request["mean"]
            div_value = quality_gate.get("response_time_deviation")
        elif quality_gate.get("check_throughput") and threshold['target'] == 'throughput':
            metric = request['throughput']
            div_value = quality_gate.get("throughput_deviation")
        elif quality_gate.get("check_error_rate") and threshold['target'] == 'error_rate':
            metric = round(float(request['ko'] / request['total']) * 100, 2) if request['total'] else 0.0
            div_value = quality_gate.get("error_rate_deviation")
        else:
            return None, None
        if threshold['comparison'] in ('gte', 'gt'):
            if comparison_method(metric, threshold['value'] + div_value):
                return "red", metric
        elif threshold['comparison'] in ('lte', 'lt'):
            if comparison_method(metric, threshold['value'] - div_value):
                return "red", metric
        elif threshold['comparison'] in ('eq',):
            if metric > (threshold['value'] + div_value) or metric < (threshold['value'] - div_value):
                return "red", metric
        return "green", metric

    # def compare_with_baseline(self, baseline=None, last_build=None):
    #     comparison_metric = self.args['comparison_metric']
    #     compare_with_baseline = []
    #     if not baseline:
    #         self.logger.warning("Baseline not found")
    #         return 0, []
    #     for request in last_build:
    #         for baseline_request in baseline:
    #             if request['request_name'] == baseline_request['request_name']:
    #                 if int(request[comparison_metric]) > int(baseline_request[comparison_metric]):
    #                     compare_with_baseline.append({"request_name": request['request_name'],
    #                                                     "response_time": request[comparison_metric],
    #                                                     "baseline": baseline_request[comparison_metric]
    #                                                 })
    #     performance_degradation_rate = round(float(len(compare_with_baseline) / len(last_build)) * 100, 2)
    #     return performance_degradation_rate, compare_with_baseline

    def compare_with_baseline_summary(self, baseline_summary, current_test_summary, quality_gate_config):
        compare_baseline_summary = []

        if quality_gate_config.get("settings", {}).get("summary_results", {}).get("check_error_rate"):
            div_value = quality_gate_config.get("settings", {}).get("summary_results", {}).get("error_rate_deviation")
            baseline_error_rate = round(float(baseline_summary["ko"] / baseline_summary["total"] * 100), 2) if baseline_summary["total"] else 0.0
            current_test_error_rate = round(float(current_test_summary["ko"] / current_test_summary["total"] * 100), 2) if current_test_summary["total"] else 0.0
            error_rate_div = current_test_error_rate - baseline_error_rate
            if error_rate_div > div_value:
                _res = {"type": "Baseline error rate",
                        "status": "Failed",
                        "message": f"Error rate for current test results - {current_test_error_rate}% is higher than error rate for baseline test - {baseline_error_rate}%"
                        }
            else:
                _res = {"type": "Baseline error rate",
                        "status": "Success",
                        "message": "Error rate for current test results is less or equal to error rate for baseline test"
                        }
            compare_baseline_summary.append(_res)

        if quality_gate_config.get("settings", {}).get("summary_results", {}).get("check_throughput"):
            div_value = quality_gate_config.get("settings", {}).get("summary_results", {}).get("throughput_deviation")
            throughput_div = float(baseline_summary["throughput"]) - float(current_test_summary["throughput"])
            if throughput_div > div_value:
                _res = {"type": "Baseline throughput",
                        "status": "Failed",
                        "message": f"Throughput for current test results - {current_test_summary['throughput']} req/sec is less baseline - {baseline_summary['throughput']} req/sec"
                        }
            else:
                _res = {"type": "Baseline throughput",
                        "status": "Success",
                        "message": "Throughput for current test results is higher or equal to throughput for baseline test"}
            compare_baseline_summary.append(_res)

        comparison_metric = quality_gate_config["baseline"].get('rt_baseline_comparison_metric', 'pct95')
        if quality_gate_config.get("settings", {}).get("summary_results", {}).get("check_response_time"):
            div_value = quality_gate_config.get("settings", {}).get("summary_results", {}).get(
                "response_time_deviation")
            response_time_div = int(current_test_summary[comparison_metric]) - int(baseline_summary[comparison_metric])
            if response_time_div > div_value:
                _res = {"type": "Baseline response time",
                        "status": "Failed",
                        "message": f"Response time for current test results by {comparison_metric} - {current_test_summary[comparison_metric]} ms is higher than response time for baseline test - {baseline_summary[comparison_metric]} ms"
                        }
            else:
                _res = {"type": "Baseline response time",
                        "status": "Success",
                        "message": f"Response time for current test results by {comparison_metric} is less or equal to response time for baseline test"
                        }
            compare_baseline_summary.append(_res)

        return compare_baseline_summary

    def compare_with_baseline_per_request(self, baseline, current_test_results, quality_gate_config):
        comparison_metric = quality_gate_config["baseline"].get('rt_baseline_comparison_metric', 'pct95')
        compare_baseline_per_request = []
        compare_baseline_per_request_details = []
        total_checks, failed = 0, 0
        for _baseline_res in baseline:
            for _res in current_test_results:
                if _baseline_res['method'] != 'All' and _baseline_res['request_name'] == _res['request_name'] and \
                        _baseline_res['method'] == _res['method']:
                    if quality_gate_config.get("settings", {}).get("per_request_results", {}).get("check_error_rate"):
                        total_checks += 1
                        baseline_error_rate = round(float(_baseline_res["ko"] / _baseline_res["total"] * 100), 2) if _baseline_res["total"] else 0.0
                        current_test_error_rate = round(float(_res["ko"] / _res["total"] * 100), 2) if _res["total"] else 0.0
                        error_rate_div = current_test_error_rate - baseline_error_rate
                        div_value = quality_gate_config.get("settings", {}).get("per_request_results", {}).get(
                            "error_rate_deviation")
                        if error_rate_div > div_value:
                            failed += 1
                            compare_baseline_per_request_details.append({"request_name": _res['request_name'],
                                                                         "target": "error_rate",
                                                                         "metric": current_test_error_rate,
                                                                         "baseline": baseline_error_rate
                                                                         })

                    if quality_gate_config.get("settings", {}).get("per_request_results", {}).get("check_throughput"):
                        total_checks += 1
                        div_value = quality_gate_config.get("settings", {}).get("summary_results", {}).get(
                            "throughput_deviation")
                        throughput_div = float(_baseline_res["throughput"]) - float(_res["throughput"])
                        if throughput_div > div_value:
                            failed += 1
                            compare_baseline_per_request_details.append({"request_name": _res['request_name'],
                                                                         "target": "throughput",
                                                                         "metric": _res["throughput"],
                                                                         "baseline": _baseline_res["throughput"]
                                                                         })

                    if quality_gate_config.get("settings", {}).get("per_request_results", {}).get(
                            "check_response_time"):
                        total_checks += 1
                        div_value = quality_gate_config.get("settings", {}).get("per_request_results", {}).get(
                            "response_time_deviation")
                        response_time_div = int(_res[comparison_metric]) - int(_baseline_res[comparison_metric])
                        if response_time_div > div_value:
                            failed += 1
                            compare_baseline_per_request_details.append({"request_name": _res['request_name'],
                                                                         "target": "response_time",
                                                                         "metric": _res[comparison_metric],
                                                                         "baseline": _baseline_res[comparison_metric]
                                                                         })

        failed_requests_rate = round(float(failed / total_checks * 100), 2) if total_checks else 0.0
        qg_failed_requests_rate = quality_gate_config.get("settings", {}).get("per_request_results", {}).get(
            "percentage_of_failed_requests", 20)
        if failed_requests_rate > qg_failed_requests_rate:
            compare_baseline_per_request.append(
                {"type": "Baseline compare per request",
                 "status": "Failed",
                 "message": f"Percentage of failed requests compare to baseline is more than {qg_failed_requests_rate}%"
                 })
        else:
            compare_baseline_per_request.append(
                {"type": "Baseline compare per request",
                 "status": "Success",
                 "message": f"Percentage of failed requests compare to baseline is less than {qg_failed_requests_rate}%"
                 })

        return compare_baseline_per_request, compare_baseline_per_request_details, failed_requests_rate

    def get_aggregated_errors(self, quality_gate_config):
        aggregated_errors = {}
        if quality_gate_config.get("settings", {}).get("summary_results", {}).get("check_error_rate"):
            with open(f"/tmp/errors_{self.build_id}.csv", "r") as csvfile:
                errors = csv.DictReader(csvfile)
                for each in errors:
                    if each['Error key'] in aggregated_errors:
                        aggregated_errors[each['Error key']]['Error count'] += 1
                    else:
                        aggregated_errors[each['Error key']] = {
                            'Request name': each['Request name'],
                            'Method': each['Method'],
                            'Request headers': each['Headers'],
                            'Error count': 1,
                            'Response code': each['Response code'],
                            'Request URL': each['URL'],
                            'Request_params': [each['Request params']],
                            'Response': [each['Response body']],
                            'Error_message': [each['Error message']],
                        }
        return aggregated_errors
