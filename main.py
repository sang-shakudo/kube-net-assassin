import json
import re
import subprocess
import click
from kubernetes import client, config as k8s_config


def selector_matches(selector: dict, labels: dict) -> bool:
    if not selector:
        return True
    return all(labels.get(k) == v for k, v in selector.items())


def is_istio_gateway(pod) -> bool:
    if not (pod.metadata.name or "").startswith("istio-ingressgateway"):
        return False
    return any(
        (c.image or "").startswith("docker.io/istio/proxyv2")
        or (c.image or "").startswith("istio/proxyv2")
        for c in (pod.spec.containers or [])
    )


_CLUSTER_SVC_RE = re.compile(r"^(?:outbound|inbound)\|(\d+)\|[^|]*\|(.+)$")


def parse_envoy_cluster_name(name: str) -> tuple[str | None, str | None, int | None]:
    m = _CLUSTER_SVC_RE.match(name)
    if not m:
        if "." not in name and "|" not in name:
            return None, None, None
        return None, None, None
    port = int(m.group(1))
    hostname = m.group(2)
    parts = hostname.split(".")
    if len(parts) >= 2:
        svc_name = parts[0]
        ns = parts[1]
        return svc_name, ns, port
    if len(parts) == 1:
        return parts[0], None, port
    return None, None, None


def find_virtualservice_for_host(virtual_services: list, host: str, namespace: str | None = None) -> dict | None:
    for vs in virtual_services:
        vs_ns = vs["metadata"]["namespace"]
        if namespace and vs_ns != namespace:
            continue
        hosts = vs.get("spec", {}).get("hosts", [])
        if host in hosts:
            return vs
    return None


def resolve_target_port(port_spec, pod) -> int | None:
    tp = port_spec.target_port
    if tp is None:
        return port_spec.port
    if isinstance(tp, int):
        return tp
    name = str(tp)
    for container in pod.spec.containers or []:
        for p in container.ports or []:
            if p.name == name:
                return p.container_port
    try:
        return int(tp)
    except (ValueError, TypeError):
        return None


def fetch_envoy_config(pod_name: str, namespace: str, kubectl_context: str, debug: bool = False) -> dict | None:
    port = 15000
    pf_cmd = None
    try:
        pf_cmd = subprocess.Popen(
            [
                "kubectl", "port-forward",
                "-n", namespace,
                "--context", kubectl_context,
                pod_name,
                f"{port}:{port}",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )

        import time
        raw = None
        for _ in range(10):
            try:
                import urllib.request
                with urllib.request.urlopen(f"http://localhost:{port}/config_dump", timeout=3) as resp:
                    raw = resp.read().decode("utf-8")
                break
            except Exception:
                time.sleep(1)
        else:
            click.echo(f"# port-forward for {namespace}/{pod_name} did not become ready", err=True)
            return None

        if pf_cmd.poll() is not None:
            _, stderr = pf_cmd.communicate(timeout=5)
            click.echo(f"# port-forward exited early: {stderr.decode(errors='replace').strip()}", err=True)
            return None

        if debug:
            click.echo(raw)

        try:
            return json.loads(raw)
        except json.JSONDecodeError as e:
            click.echo(f"# Invalid JSON: {e}", err=True)
            click.echo(f"# Response preview: {repr(raw[:200])}", err=True)
            return None

    except FileNotFoundError:
        click.echo("# kubectl not found in PATH", err=True)
        return None
    except Exception as e:
        click.echo(f"# Could not fetch envoy config: {e}", err=True)
        return None
    finally:
        if pf_cmd and pf_cmd.poll() is None:
            pf_cmd.terminate()
            pf_cmd.wait(timeout=5)


def extract_envoy_data(config_dump: dict) -> dict:
    listeners_by_port: dict[int, dict] = {}
    route_configs: dict[str, dict] = {}
    clusters_info: dict[str, dict] = {}
    endpoints_info: dict[str, list[str]] = {}

    for cfg in config_dump.get("configs", []):
        for raw in cfg.get("dynamic_listeners", []):
            listener = raw.get("active_state", {}).get("listener", raw)
            _parse_listener(listener, listeners_by_port)
        for raw in cfg.get("static_listeners", []):
            listener = raw.get("listener", raw)
            _parse_listener(listener, listeners_by_port)

        for rc in cfg.get("dynamic_route_configs", []):
            route = rc.get("route_config", {})
            name = route.get("name", "")
            if name:
                route_configs[name] = route
        for rc in cfg.get("static_route_configs", []):
            route = rc.get("route_config", {})
            name = route.get("name", "")
            if name:
                route_configs[name] = route

        for c in cfg.get("dynamic_active_clusters", []):
            cluster = c.get("cluster", {})
            name = cluster.get("name", "")
            if name:
                clusters_info[name] = cluster
        for c in cfg.get("static_clusters", []):
            cluster = c.get("cluster", {})
            name = cluster.get("name", "")
            if name:
                clusters_info[name] = cluster

        for ep in cfg.get("dynamic_endpoint_configs", []):
            _parse_endpoint_config(ep.get("endpoint_config", {}), endpoints_info)
        for ep in cfg.get("static_endpoint_configs", []):
            _parse_endpoint_config(ep.get("endpoint_config", {}), endpoints_info)

    return {
        "listeners": listeners_by_port,
        "routes": route_configs,
        "clusters": clusters_info,
        "endpoints": endpoints_info,
    }


def _parse_listener(listener: dict, result: dict):
    name = listener.get("name", "")
    addr = listener.get("address", {})
    socket = addr.get("socket_address", {})
    port = socket.get("port_value")
    if port is None:
        return

    filter_chains_info: list[dict] = []
    for fc in listener.get("filter_chains", []):
        fc_info = _parse_filter_chain(fc)
        if fc_info:
            filter_chains_info.append(fc_info)

    result[int(port)] = {"name": name, "filter_chains": filter_chains_info}


def _parse_endpoint_config(ep_config: dict, result: dict):
    cluster_name = ep_config.get("cluster_name", "")
    eps = []
    for locality in ep_config.get("endpoints", []):
        for lbep in locality.get("lb_endpoints", []):
            endpoint = lbep.get("endpoint", {})
            addr = endpoint.get("address", {})
            socket = addr.get("socket_address", {})
            ip = socket.get("address", "")
            port_val = socket.get("port_value", "")
            if ip:
                eps.append(f"{ip}:{port_val}" if port_val else ip)
    if cluster_name and eps:
        result.setdefault(cluster_name, []).extend(eps)


def _parse_filter_chain(fc: dict) -> dict | None:
    route_config_name = None
    inline_route = None
    server_names = fc.get("filter_chain_match", {}).get("server_names", [])

    for f in fc.get("filters", []):
        tc = f.get("typed_config", {})

        rds = tc.get("rds")
        if isinstance(rds, dict):
            route_config_name = rds.get("route_config_name") or rds.get("configSourceName")
            if route_config_name:
                break

        rcn = tc.get("route_config_name") or tc.get("routeConfigName")
        if rcn:
            route_config_name = rcn
            break

        inline = tc.get("route_config") or tc.get("routeConfig")
        if isinstance(inline, dict):
            inline_route = inline
            rc_name = inline.get("name", "")
            if rc_name:
                route_config_name = rc_name
            break

    return {
        "route_config_name": route_config_name,
        "inline_route_config": inline_route,
        "server_names": server_names,
    }


def _extract_routing_from_route(route_config: dict) -> list[dict]:
    routes_info: list[dict] = []
    for vh in route_config.get("virtual_hosts", []):
        domains = vh.get("domains", [])
        for route in vh.get("routes", []):
            match = route.get("match", {})
            prefix = match.get("prefix", "")
            path = match.get("path", "")
            path_separate = match.get("path_separate_match", "")
            match_str = path or prefix or path_separate or "*"

            action = route.get("route", {})
            cluster = ""
            if isinstance(action, dict):
                cluster = action.get("cluster", "")
                if not cluster:
                    weighted = action.get("weighted_clusters", {}).get("clusters", [])
                    if weighted:
                        cluster = ",".join(
                            w.get("name", "") for w in weighted if isinstance(w, dict)
                        )

            routes_info.append({
                "domains": domains,
                "match": match_str,
                "cluster": cluster,
            })
    return routes_info


def extract_clusters_from_route(route_config: dict) -> list[str]:
    clusters = []
    for vh in route_config.get("virtual_hosts", []):
        for route in vh.get("routes", []):
            action = route.get("route", {})
            if isinstance(action, dict):
                cn = action.get("cluster", "")
                if cn:
                    clusters.append(cn)
                for wc in action.get("weighted_clusters", {}).get("clusters", []):
                    name = wc.get("name", "") if isinstance(wc, dict) else wc
                    if name:
                        clusters.append(name)
            elif isinstance(action, str):
                clusters.append(action)
    return clusters


@click.group()
@click.option("--context", default="default", help="Kubernetes context to use.")
@click.option("--debug", is_flag=True, help="Show raw Envoy config dump output.")
@click.pass_context
def main(ctx, context, debug):
    ctx.ensure_object(dict)
    ctx.obj["context"] = context
    ctx.obj["debug"] = debug


@main.command()
@click.pass_context
def tree(ctx):
    _run_tree(ctx)


def _run_tree(ctx):
    context = ctx.obj["context"]
    debug = ctx.obj["debug"]
    k8s_config.load_kube_config(context=context)

    v1 = client.CoreV1Api()
    custom = client.CustomObjectsApi()

    services = v1.list_service_for_all_namespaces().items
    pods = v1.list_pod_for_all_namespaces().items
    virtual_services = custom.list_cluster_custom_object(
        group="networking.istio.io", version="v1beta1", plural="virtualservices"
    ).get("items", [])
    auth_policies = custom.list_cluster_custom_object(
        group="security.istio.io", version="v1beta1", plural="authorizationpolicies"
    ).get("items", [])

    svc_lookup: dict[str, dict] = {}
    for svc in services:
        key = f"{svc.metadata.namespace}/{svc.metadata.name}"
        svc_lookup[key] = svc

    pods_by_ns: dict[str, list] = {}
    for pod in pods:
        pods_by_ns.setdefault(pod.metadata.namespace, []).append(pod)

    ns_data: dict[str, dict] = {}
    for svc in services:
        ns = svc.metadata.namespace
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["services"].append(svc)
    for pod in pods:
        ns = pod.metadata.namespace
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["pods"].append(pod)
    for ap in auth_policies:
        ns = ap["metadata"]["namespace"]
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["auth_policies"].append(ap)

    for ns in sorted(ns_data):
        data = ns_data[ns]
        lb_services = sorted(
            [s for s in data["services"] if s.spec.type == "LoadBalancer"],
            key=lambda s: s.metadata.name,
        )
        if not lb_services:
            continue

        click.echo(ns + "/")

        for lb_idx, lb_svc in enumerate(lb_services):
            lb_name = lb_svc.metadata.name
            lb_selector = lb_svc.spec.selector or {}
            is_last_lb = lb_idx == len(lb_services) - 1
            prefix = "└── " if is_last_lb else "├── "
            child_prefix = "    " if is_last_lb else "│   "

            lb_selector_str = ", ".join(f"{k}={v}" for k, v in lb_selector.items()) if lb_selector else "*"
            lb_ports = lb_svc.spec.ports or []
            port_strs = [f"{p.port}->{p.target_port or p.port}" for p in lb_ports]
            click.echo(f"{prefix}LB: {lb_name} [{lb_selector_str}]  {', '.join(port_strs)}")

            matched_pods = sorted(
                [p for p in data["pods"] if selector_matches(lb_selector, p.metadata.labels or {})],
                key=lambda p: p.metadata.name,
            )

            gateway_pod = next((p for p in matched_pods if is_istio_gateway(p)), None)

            if gateway_pod:
                _render_gateway(
                    lb_svc, gateway_pod, data, child_prefix, context, debug,
                    svc_lookup, pods_by_ns, virtual_services,
                )
            else:
                _render_regular_lb(matched_pods, data, child_prefix)


def _render_gateway(lb_svc, gateway_pod, data: dict, prefix: str, kubectl_context: str, debug: bool,
                     svc_lookup: dict, pods_by_ns: dict, virtual_services: list):
    pod_name = gateway_pod.metadata.name
    namespace = gateway_pod.metadata.namespace
    lb_ports = lb_svc.spec.ports or []

    envoy_data = fetch_envoy_config(pod_name, namespace, kubectl_context, debug)
    if envoy_data is None:
        click.echo(f"{prefix}└── (could not fetch envoy config)")
        return

    extracted = extract_envoy_data(envoy_data)
    listeners = extracted["listeners"]
    routes = extracted["routes"]

    gateway_labels = gateway_pod.metadata.labels or {}
    ap_names = sorted(
        ap["metadata"]["name"]
        for ap in data["auth_policies"]
        if _ap_matches(ap, gateway_labels)
    )

    total_top = len(lb_ports) + len(ap_names)
    idx = 0

    for port_idx, port_spec in enumerate(lb_ports):
        target_port = resolve_target_port(port_spec, gateway_pod)
        idx += 1
        is_last_port = idx == total_top

        p_prefix = "└── " if is_last_port else "├── "
        click.echo(f"{prefix}{p_prefix}:{port_spec.port} -> :{target_port}")

        sub_prefix = prefix + ("    " if is_last_port else "│   ")

        if target_port is None:
            continue

        listener = listeners.get(int(target_port))
        if listener is None:
            continue

        fc_list = listener.get("filter_chains", [])
        fc_total = len(fc_list)
        for fc_idx, fc in enumerate(fc_list):
            is_last_fc = fc_idx == fc_total - 1
            fc_prefix = "└── " if is_last_fc else "├── "
            sn = fc.get("server_names", [])
            sn_str = f" [SNI: {', '.join(sn)}]" if sn else ""
            click.echo(f"{sub_prefix}{fc_prefix}route: {fc.get('route_config_name', '(inline)')}{sn_str}")

            rc_name = fc.get("route_config_name")
            route_config = None
            if rc_name and rc_name in routes:
                route_config = routes[rc_name]
            elif fc.get("inline_route_config"):
                route_config = fc["inline_route_config"]

            if route_config is None:
                continue

            routing = _extract_routing_from_route(route_config)
            route_child_prefix = sub_prefix + ("    " if is_last_fc else "│   ")

            by_domain: dict[str, list[dict]] = {}
            domain_order: list[str] = []
            for entry in routing:
                domains = entry["domains"]
                dom_str = ", ".join(domains) if domains else "*"
                if dom_str not in by_domain:
                    domain_order.append(dom_str)
                by_domain.setdefault(dom_str, []).append(entry)

            for d_idx, dom_str in enumerate(domain_order):
                entries = by_domain[dom_str]
                is_last_domain = d_idx == len(domain_order) - 1
                d_prefix = "└── " if is_last_domain else "├── "
                click.echo(f"{route_child_prefix}{d_prefix}{dom_str}")

                path_prefix = route_child_prefix + ("    " if is_last_domain else "│   ")

                for e_idx, entry in enumerate(entries):
                    cluster = entry["cluster"]
                    is_last_entry = e_idx == len(entries) - 1

                    entry_prefix = "└── " if is_last_entry else "├── "
                    click.echo(f"{path_prefix}{entry_prefix}{entry['match']} -> {cluster}")

                    if is_last_entry:
                        k8s_prefix = path_prefix + "    "
                    else:
                        k8s_prefix = path_prefix + "│   "

                    # VS lookup by domain
                    vs = find_virtualservice_for_host(virtual_services, dom_str)
                    if vs:
                        vs_name = vs["metadata"]["name"]
                        vs_ns = vs["metadata"]["namespace"]
                        click.echo(f"{k8s_prefix}├── vs: {vs_name}.{vs_ns}")

                    # Service + pods from cluster name
                    svc_name, svc_ns, svc_port = parse_envoy_cluster_name(cluster)
                    svc_key = f"{svc_ns}/{svc_name}" if svc_ns and svc_name else None
                    svc_obj = svc_lookup.get(svc_key) if svc_key else None

                    if svc_obj:
                        svc_selector = svc_obj.spec.selector or {}
                        matched_svc_pods = sorted(
                            [p for p in pods_by_ns.get(svc_ns or "", [])
                             if selector_matches(svc_selector, p.metadata.labels or {})],
                            key=lambda p: p.metadata.name,
                        )

                        safe_svc_port = svc_port or next(
                            (p.port for p in (svc_obj.spec.ports or []) if p.port == svc_port), None
                        ) or (svc_obj.spec.ports[0].port if svc_obj.spec.ports else 0)

                        click.echo(f"{k8s_prefix}├── svc: {svc_name}.{svc_ns}:{safe_svc_port}")
                        pod_prefix = k8s_prefix + "│   "
                        for pod_idx, pod in enumerate(matched_svc_pods):
                            is_last_pod_item = pod_idx == len(matched_svc_pods) - 1
                            pp = "└── " if is_last_pod_item else "├── "
                            click.echo(f"{pod_prefix}{pp}pod: {pod.metadata.name}")

    for ap_idx, ap_name in enumerate(ap_names):
        idx += 1
        is_last = idx == total_top
        ap_prefix = "└── " if is_last else "├── "
        click.echo(f"{prefix}{ap_prefix}ap: {ap_name}")


def _ap_matches(ap: dict, gateway_labels: dict) -> bool:
    sel = ap.get("spec", {}).get("selector", {}).get("matchLabels", {}) or {}
    if not sel:
        return True
    return selector_matches(sel, gateway_labels)


def _render_regular_lb(matched_pods, data: dict, prefix: str):
    for p_idx, pod in enumerate(matched_pods):
        is_last_pod = p_idx == len(matched_pods) - 1
        p_prefix = "└── " if is_last_pod else "├── "
        click.echo(f"{prefix}{p_prefix}pod: {pod.metadata.name}")

        pod_labels = pod.metadata.labels or {}
        pod_prefix = prefix + ("    " if is_last_pod else "│   ")

        ap_names = sorted(
            ap["metadata"]["name"]
            for ap in data["auth_policies"]
            if _ap_matches_pod(ap, pod_labels)
        )
        for ap_name in ap_names:
            click.echo(f"{pod_prefix}├── ap: {ap_name}")


def _ap_matches_pod(ap: dict, pod_labels: dict) -> bool:
    sel = ap.get("spec", {}).get("selector", {}).get("matchLabels", {}) or {}
    if not sel:
        return True
    return selector_matches(sel, pod_labels)


def _collect_graph_nodes_edges(all_ns_data, context, debug, svc_lookup, pods_by_ns, virtual_services):
    nodes = []
    edges = []
    seen_nodes = set()

    def add_node(nid, label, kind, ns=""):
        if nid not in seen_nodes:
            seen_nodes.add(nid)
            nodes.append({"data": {"id": nid, "label": label, "kind": kind, "ns": ns}})

    for ns, data in all_ns_data.items():
        lb_services = sorted(
            [s for s in data["services"] if s.spec.type == "LoadBalancer"],
            key=lambda s: s.metadata.name,
        )
        if not lb_services:
            continue

        for lb_svc in lb_services:
            lb_id = f"lb:{ns}/{lb_svc.metadata.name}"
            lb_selector = lb_svc.spec.selector or {}
            add_node(lb_id, lb_svc.metadata.name, "lb", ns)

            matched_pods = sorted(
                [p for p in data["pods"] if selector_matches(lb_selector, p.metadata.labels or {})],
                key=lambda p: p.metadata.name,
            )

            gateway_pod = next((p for p in matched_pods if is_istio_gateway(p)), None)

            if gateway_pod:
                gw_id = f"gw:{ns}/{gateway_pod.metadata.name}"
                add_node(gw_id, gateway_pod.metadata.name, "gateway", ns)

                pod_name = gateway_pod.metadata.name
                namespace = gateway_pod.metadata.namespace
                envoy_data = fetch_envoy_config(pod_name, namespace, context, debug)
                if envoy_data is None:
                    edges.append({"data": {"source": lb_id, "target": gw_id, "label": ""}})
                    continue

                extracted = extract_envoy_data(envoy_data)
                listeners = extracted["listeners"]
                routes = extracted["routes"]

                lb_ports = lb_svc.spec.ports or []
                for port_spec in lb_ports:
                    target_port = resolve_target_port(port_spec, gateway_pod)
                    if target_port is None:
                        target_port = port_spec.port

                    port_id = f"port:{ns}/{lb_svc.metadata.name}/{port_spec.port}-{target_port}"
                    add_node(port_id, f":{port_spec.port} → :{target_port}", "port", ns)
                    edges.append({"data": {"source": lb_id, "target": port_id, "label": ""}})
                    edges.append({"data": {"source": port_id, "target": gw_id, "label": ""}})

                    listener = listeners.get(int(target_port))
                    if listener is None:
                        continue

                    for fc in listener.get("filter_chains", []):
                        rc_name = fc.get("route_config_name")
                        route_config = None
                        if rc_name and rc_name in routes:
                            route_config = routes[rc_name]
                        elif fc.get("inline_route_config"):
                            route_config = fc["inline_route_config"]
                        if route_config is None:
                            continue

                        sn = fc.get("server_names", [])
                        route_label = rc_name or "(inline)"
                        if sn:
                            route_label += f"\nSNI: {', '.join(sn)}"
                        route_id = f"route:{ns}/{lb_svc.metadata.name}/{rc_name or 'inline'}:{target_port}"
                        add_node(route_id, route_label, "route", ns)
                        edges.append({"data": {"source": gw_id, "target": route_id, "label": f":{target_port}"}})

                        routing = _extract_routing_from_route(route_config)

                        by_domain: dict[str, list[dict]] = {}
                        domain_order: list[str] = []
                        for entry in routing:
                            domains = entry["domains"]
                            dom_str = ", ".join(domains) if domains else "*"
                            if dom_str not in by_domain:
                                domain_order.append(dom_str)
                            by_domain.setdefault(dom_str, []).append(entry)

                        for dom_str in domain_order:
                            entries = by_domain[dom_str]

                            vs = find_virtualservice_for_host(virtual_services, dom_str)

                            if vs:
                                vs_id = f"vs:{vs['metadata']['namespace']}/{vs['metadata']['name']}"
                                add_node(vs_id, vs["metadata"]["name"], "vs", vs["metadata"]["namespace"])
                                edges.append({"data": {"source": route_id, "target": vs_id, "label": dom_str}})
                                host_target_id = vs_id
                            else:
                                host_id = f"host:{dom_str}"
                                add_node(host_id, dom_str, "host", ns)
                                edges.append({"data": {"source": route_id, "target": host_id, "label": ""}})
                                host_target_id = host_id

                            for entry in entries:
                                cluster = entry["cluster"]
                                svc_name, svc_ns, svc_port = parse_envoy_cluster_name(cluster)
                                svc_key = f"{svc_ns}/{svc_name}" if svc_ns and svc_name else None
                                svc_obj = svc_lookup.get(svc_key) if svc_key else None

                                if svc_obj:
                                    svc_id = f"svc:{svc_ns}/{svc_name}"
                                    safe_svc_port = svc_port or next(
                                        (p.port for p in (svc_obj.spec.ports or []) if p.port == svc_port), None
                                    ) or (svc_obj.spec.ports[0].port if svc_obj.spec.ports else 0)
                                    add_node(svc_id, f"{svc_name}:{safe_svc_port}", "svc", svc_ns)
                                    edges.append({"data": {"source": host_target_id, "target": svc_id, "label": entry["match"]}})

                                    svc_selector = svc_obj.spec.selector or {}
                                    for pod in sorted(
                                        [p for p in pods_by_ns.get(svc_ns or "", [])
                                         if selector_matches(svc_selector, p.metadata.labels or {})],
                                        key=lambda p: p.metadata.name,
                                    ):
                                        pod_id = f"pod:{pod.metadata.namespace}/{pod.metadata.name}"
                                        add_node(pod_id, pod.metadata.name, "pod", pod.metadata.namespace)
                                        edges.append({"data": {"source": svc_id, "target": pod_id, "label": ""}})
                                else:
                                    cluster_id = f"cluster:{cluster}"
                                    add_node(cluster_id, cluster, "cluster", "")
                                    edges.append({"data": {"source": host_target_id, "target": cluster_id, "label": entry["match"]}})

                for ap in data["auth_policies"]:
                    sel = ap.get("spec", {}).get("selector", {}).get("matchLabels", {}) or {}
                    if not sel or selector_matches(sel, gateway_pod.metadata.labels or {}):
                        ap_id = f"ap:{ns}/{ap['metadata']['name']}"
                        add_node(ap_id, ap["metadata"]["name"], "ap", ns)
                        edges.append({"data": {"source": gw_id, "target": ap_id, "label": "authz"}})
            else:
                for pod in matched_pods:
                    pod_id = f"pod:{pod.metadata.namespace}/{pod.metadata.name}"
                    add_node(pod_id, pod.metadata.name, "pod", pod.metadata.namespace)
                    edges.append({"data": {"source": lb_id, "target": pod_id, "label": ""}})

    return nodes, edges


_HTML_TEMPLATE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>kube-net-assassin</title>
<script src="https://cdnjs.cloudflare.com/ajax/libs/cytoscape/3.31.4/cytoscape.min.js"></script>
<script src="https://unpkg.com/dagre@0.8.5/dist/dagre.min.js"></script>
<script src="https://unpkg.com/cytoscape-dagre@2.5.0/cytoscape-dagre.js"></script>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #1a1a2e; color: #e0e0e0; }
#cy { width: 100vw; height: 100vh; }
#legend {
  position: absolute; top: 12px; left: 12px; background: rgba(26,26,46,0.92);
  border: 1px solid #333; border-radius: 8px; padding: 10px 14px; z-index: 999;
  font-size: 13px; line-height: 1.8;
}
#legend b { margin-right: 6px; }
.dot { display: inline-block; width: 12px; height: 12px; border-radius: 3px; vertical-align: middle; margin-right: 4px; }
#tooltip {
  display: none; position: absolute; background: #2a2a3e; border: 1px solid #555;
  border-radius: 6px; padding: 8px 12px; font-size: 12px; max-width: 320px;
  z-index: 1000; pointer-events: none;
}
</style>
</head>
<body>
<div id="cy"></div>
<div id="legend">
  <div><span class="dot" style="background:#4A90D9"></span><b>LoadBalancer</b></div>
  <div><span class="dot" style="background:#00BCD4"></span><b>Gateway</b></div>
  <div><span class="dot" style="background:#7BB3E0"></span><b>Port</b></div>
  <div><span class="dot" style="background:#F5A623"></span><b>Route</b></div>
  <div><span class="dot" style="background:#50E3C2"></span><b>VirtualService</b></div>
  <div><span class="dot" style="background:#BD10E0"></span><b>Host</b></div>
  <div><span class="dot" style="background:#7ED321"></span><b>Service</b></div>
  <div><span class="dot" style="background:#F8E71C"></span><b>Cluster</b></div>
  <div><span class="dot" style="background:#9E9E9E"></span><b>Pod</b></div>
  <div><span class="dot" style="background:#D0021B"></span><b>AuthPolicy</b></div>
</div>
<div id="tooltip"></div>
<script>
var nodes = __NODES__;
var edges = __EDGES__;

var cy = cytoscape({
  container: document.getElementById('cy'),
  elements: { nodes: nodes, edges: edges },
  layout: {
    name: 'dagre',
    rankDir: 'LR',
    nodeSep: 50,
    rankSep: 120,
    spacingFactor: 1.2,
  },
  style: [
    {
      selector: 'node',
      style: {
        'label': 'data(label)',
        'text-wrap': 'wrap',
        'text-valign': 'center',
        'text-halign': 'center',
        'font-size': '11px',
        'color': '#fff',
        'width': 'label',
        'height': 'label',
        'padding': '8px',
        'shape': 'round-rectangle',
        'background-color': '#555',
        'text-outline-width': 0,
        'text-outline-color': '#000',
        'border-width': 1.5,
        'border-color': '#888',
        'font-family': '-apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif',
      }
    },
    { selector: 'node[kind="lb"]',      style: { 'background-color': '#4A90D9', 'border-color': '#6AB0F9', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="gateway"]',  style: { 'background-color': '#00BCD4', 'border-color': '#26C6DA', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="port"]',     style: { 'background-color': '#7BB3E0', 'border-color': '#99CCEE', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="route"]',    style: { 'background-color': '#F5A623', 'border-color': '#FFBF40', 'color': '#1a1a2e', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="vs"]',       style: { 'background-color': '#50E3C2', 'border-color': '#70F5D5', 'color': '#1a1a2e', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="host"]',     style: { 'background-color': '#BD10E0', 'border-color': '#D540FF', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="svc"]',      style: { 'background-color': '#7ED321', 'border-color': '#9FE84D', 'color': '#1a1a2e', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="cluster"]',  style: { 'background-color': '#F8E71C', 'border-color': '#FFEB3B', 'color': '#1a1a2e', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="pod"]',      style: { 'background-color': '#9E9E9E', 'border-color': '#BDBDBD', 'color': '#1a1a2e', 'shape': 'round-rectangle' } },
    { selector: 'node[kind="ap"]',       style: { 'background-color': '#D0021B', 'border-color': '#F44336', 'shape': 'round-rectangle' } },
    {
      selector: 'edge',
      style: {
        'width': 1.5,
        'line-color': '#888',
        'target-arrow-color': '#888',
        'target-arrow-shape': 'triangle',
        'curve-style': 'bezier',
        'label': 'data(label)',
        'font-size': '10px',
        'color': '#bbb',
        'text-rotation': 'autorotate',
        'text-outline-width': 2,
        'text-outline-color': '#1a1a2e',
      }
    },
    {
      selector: 'edge[label="authz"]',
      style: { 'line-style': 'dashed', 'line-color': '#D0021B', 'target-arrow-color': '#D0021B' }
    },
    {
      selector: 'node:selected',
      style: { 'border-width': 3, 'border-color': '#fff' }
    },
  ],
});

var tooltip = document.getElementById('tooltip');
cy.on('mouseover', 'node', function(e){
  var d = e.target.data();
  tooltip.innerHTML = '<b>' + d.label.replace(/\\n/g,' ') + '</b><br/>type: ' + d.kind + (d.ns ? '<br/>ns: ' + d.ns : '');
  tooltip.style.display = 'block';
});
cy.on('tapdrag', 'node', function(e){
  var pos = e.renderedPosition;
  tooltip.style.left = (pos.x + 15) + 'px';
  tooltip.style.top = (pos.y - 10) + 'px';
});
cy.on('mouseout', 'node', function(){ tooltip.style.display = 'none'; });
</script>
</body>
</html>"""


@main.command()
@click.option("--output", "-o", default="network.html", help="Output HTML file path.")
@click.pass_context
def diagram(ctx, output):
    nodes, edges = _build_diagram_data(ctx)
    html = _HTML_TEMPLATE.replace("__NODES__", json.dumps(nodes)).replace("__EDGES__", json.dumps(edges))
    with open(output, "w") as f:
        f.write(html)
    click.echo(output)


def _build_diagram_data(ctx):
    context = ctx.obj["context"]
    debug = ctx.obj["debug"]
    k8s_config.load_kube_config(context=context)

    v1 = client.CoreV1Api()
    custom = client.CustomObjectsApi()

    services = v1.list_service_for_all_namespaces().items
    pods = v1.list_pod_for_all_namespaces().items
    virtual_services = custom.list_cluster_custom_object(
        group="networking.istio.io", version="v1beta1", plural="virtualservices"
    ).get("items", [])
    auth_policies = custom.list_cluster_custom_object(
        group="security.istio.io", version="v1beta1", plural="authorizationpolicies"
    ).get("items", [])

    svc_lookup: dict[str, dict] = {}
    for svc in services:
        key = f"{svc.metadata.namespace}/{svc.metadata.name}"
        svc_lookup[key] = svc

    pods_by_ns: dict[str, list] = {}
    for pod in pods:
        pods_by_ns.setdefault(pod.metadata.namespace, []).append(pod)

    ns_data: dict[str, dict] = {}
    for svc in services:
        ns = svc.metadata.namespace
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["services"].append(svc)
    for pod in pods:
        ns = pod.metadata.namespace
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["pods"].append(pod)
    for ap in auth_policies:
        ns = ap["metadata"]["namespace"]
        ns_data.setdefault(ns, {"services": [], "pods": [], "auth_policies": []})
        ns_data[ns]["auth_policies"].append(ap)

    return _collect_graph_nodes_edges(ns_data, context, debug, svc_lookup, pods_by_ns, virtual_services)


if __name__ == "__main__":
    main()