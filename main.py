import json
import re
import subprocess
from datetime import datetime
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
    _run_tree(ctx, generate_diagram=False)


@main.command()
@click.pass_context
def diagram(ctx):
    _run_tree(ctx, generate_diagram=True)


def _run_tree(ctx, generate_diagram: bool):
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

    all_edges: list[tuple[str, str, str]] = []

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
                if generate_diagram:
                    edges = _collect_graph_edges(
                        lb_svc, gateway_pod, data, context, debug,
                        svc_lookup, pods_by_ns, virtual_services,
                    )
                    all_edges.extend(edges)
            else:
                _render_regular_lb(matched_pods, data, child_prefix)
                if generate_diagram:
                    lb_id = f"lb:{lb_svc.metadata.namespace}/{lb_svc.metadata.name}"
                    for pod in matched_pods:
                        pod_id = f"pod:{pod.metadata.namespace}/{pod.metadata.name}"
                        all_edges.append((lb_id, pod_id, ""))

    if generate_diagram and all_edges:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        output_path = f"{timestamp}_diagram.png"
        click.echo(f"\nGenerating diagram: {output_path}")
        _render_diagram(all_edges, output_path)
        click.echo(output_path)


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


def _collect_graph_edges(lb_svc, gateway_pod, data: dict, kubectl_context: str, debug: bool,
                         svc_lookup: dict, pods_by_ns: dict, virtual_services: list) -> list[tuple[str, str, str]]:
    edges: list[tuple[str, str, str]] = []
    lb_id = f"lb:{lb_svc.metadata.namespace}/{lb_svc.metadata.name}"

    pod_name = gateway_pod.metadata.name
    namespace = gateway_pod.metadata.namespace
    lb_ports = lb_svc.spec.ports or []

    envoy_data = fetch_envoy_config(pod_name, namespace, kubectl_context, debug)
    if envoy_data is None:
        return edges

    extracted = extract_envoy_data(envoy_data)
    listeners = extracted["listeners"]
    routes = extracted["routes"]

    for port_spec in lb_ports:
        target_port = resolve_target_port(port_spec, gateway_pod)
        if target_port is None:
            continue

        port_id = f"port:{port_spec.port}->{target_port}"
        edges.append((lb_id, port_id, f":{port_spec.port}->:{target_port}"))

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

            route_id = f"route:{rc_name or '(inline)'}"
            edges.append((port_id, route_id, ""))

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
                domain_id = f"host:{dom_str}"
                edges.append((route_id, domain_id, ""))

                vs = find_virtualservice_for_host(virtual_services, dom_str)
                if vs:
                    vs_id = f"vs:{vs['metadata']['namespace']}/{vs['metadata']['name']}"
                    edges.append((domain_id, vs_id, ""))

                for entry in entries:
                    cluster = entry["cluster"]
                    path_label = entry["match"]
                    cluster_id = f"cluster:{cluster}"

                    svc_name, svc_ns, svc_port = parse_envoy_cluster_name(cluster)
                    edges.append((domain_id, cluster_id, path_label))

                    svc_key = f"{svc_ns}/{svc_name}" if svc_ns and svc_name else None
                    svc_obj = svc_lookup.get(svc_key) if svc_key else None
                    if svc_obj:
                        svc_id = f"svc:{svc_ns}/{svc_name}:{svc_port or 0}"
                        edges.append((cluster_id, svc_id, ""))

                        svc_selector = svc_obj.spec.selector or {}
                        for pod in pods_by_ns.get(svc_ns or "", []):
                            if selector_matches(svc_selector, pod.metadata.labels or {}):
                                pod_id = f"pod:{pod.metadata.namespace}/{pod.metadata.name}"
                                edges.append((svc_id, pod_id, ""))

    gateway_labels = gateway_pod.metadata.labels or {}
    for ap in data["auth_policies"]:
        sel = ap.get("spec", {}).get("selector", {}).get("matchLabels", {}) or {}
        if not sel or selector_matches(sel, gateway_labels):
            ap_id = f"ap:{ap['metadata']['namespace']}/{ap['metadata']['name']}"
            edges.append((lb_id, ap_id, ""))

    return edges


def _render_diagram(all_edges: list[tuple[str, str, str]], output_path: str):
    node_styles: dict[str, dict] = {}
    added_nodes: set[str] = set()

    for src, dst, _ in all_edges:
        for nid in (src, dst):
            if nid not in added_nodes:
                added_nodes.add(nid)
                kind = nid.split(":")[0]
                label = nid.split(":", 1)[1] if ":" in nid else nid
                if kind == "lb":
                    node_styles[nid] = {"label": label, "shape": "box", "style": "filled", "fillcolor": "#4A90D9", "fontcolor": "white"}
                elif kind == "port":
                    node_styles[nid] = {"label": label, "shape": "circle", "style": "filled", "fillcolor": "#7BB3E0", "fontcolor": "white"}
                elif kind == "route":
                    node_styles[nid] = {"label": label, "shape": "diamond", "style": "filled", "fillcolor": "#F5A623", "fontcolor": "white"}
                elif kind == "host":
                    node_styles[nid] = {"label": label, "shape": "ellipse", "style": "filled", "fillcolor": "#BD10E0", "fontcolor": "white"}
                elif kind == "vs":
                    node_styles[nid] = {"label": label, "shape": "hexagon", "style": "filled", "fillcolor": "#50E3C2", "fontcolor": "black"}
                elif kind == "cluster":
                    node_styles[nid] = {"label": label, "shape": "parallelogram", "style": "filled", "fillcolor": "#F8E71C", "fontcolor": "black"}
                elif kind == "svc":
                    node_styles[nid] = {"label": label, "shape": "box", "style": "filled,rounded", "fillcolor": "#7ED321", "fontcolor": "black"}
                elif kind == "pod":
                    node_styles[nid] = {"label": label, "shape": "circle", "style": "filled", "fillcolor": "#E8E8E8", "fontcolor": "black"}
                elif kind == "ap":
                    node_styles[nid] = {"label": label, "shape": "octagon", "style": "filled", "fillcolor": "#D0021B", "fontcolor": "white"}
                else:
                    node_styles[nid] = {"label": label, "shape": "box", "style": "", "fillcolor": "white", "fontcolor": "black"}

    dot_lines = [
        "digraph network {",
        '  rankdir=TB;',
        '  node [fontname="Helvetica", fontsize=10];',
        '  edge [fontname="Helvetica", fontsize=8];',
    ]

    for nid, style in node_styles.items():
        label = style["label"].replace('"', '\\"')
        shape = style["shape"]
        fillcolor = style["fillcolor"]
        fontcolor = style["fontcolor"]
        extra_style = style.get("style", "")
        dot_style = extra_style if extra_style else "filled"
        dot_lines.append(f'  "{nid}" [label="{label}", shape={shape}, style="{dot_style}", fillcolor="{fillcolor}", fontcolor="{fontcolor}"];')

    for src, dst, label in all_edges:
        if label:
            lbl = label.replace('"', '\\"')
            dot_lines.append(f'  "{src}" -> "{dst}" [label="{lbl}"];')
        else:
            dot_lines.append(f'  "{src}" -> "{dst}";')

    dot_lines.append("}")

    dot_source = "\n".join(dot_lines)

    try:
        import graphviz as gv
        src = gv.Source(dot_source)
        fmt = output_path.rsplit(".", 1)[-1]
        rendered = src.pipe(format=fmt if fmt in ("png", "svg", "pdf") else "png")
        with open(output_path, "wb") as f:
            f.write(rendered)
        return
    except Exception:
        pass

    import shutil
    if shutil.which("dot"):
        import tempfile
        with tempfile.NamedTemporaryFile(mode="w", suffix=".dot", delete=False) as f:
            f.write(dot_source)
            dot_path = f.name
        fmt = output_path.rsplit(".", 1)[-1]
        fmt_flag = fmt if fmt in ("png", "svg", "pdf") else "png"
        out_path = output_path if output_path.endswith(f".{fmt_flag}") else output_path.rsplit(".", 1)[0] + f".{fmt_flag}"
        subprocess.run(["dot", f"-T{fmt_flag}", "-o", out_path, dot_path], check=True)
        import os
        os.unlink(dot_path)
        if out_path != output_path:
            import os as _os
            _os.rename(out_path, output_path)
        return

    from PIL import Image, ImageDraw, ImageFont
    _render_diagram_pillow(all_edges, node_styles, output_path)


def _render_diagram_pillow(all_edges: list[tuple[str, str, str]], node_styles: dict, output_path: str):
    from PIL import Image, ImageDraw, ImageFont

    node_ids = list(node_styles.keys())
    n_nodes = len(node_ids)
    if n_nodes == 0:
        return

    cols = max(1, int(n_nodes**0.5))
    rows = (n_nodes + cols - 1) // cols
    cell_w, cell_h = 220, 60
    pad_x, pad_y = 40, 40
    img_w = cols * cell_w + 2 * pad_x
    img_h = rows * cell_h + 2 * pad_y + 40

    positions: dict[str, tuple[int, int]] = {}
    for i, nid in enumerate(node_ids):
        r, c = divmod(i, cols)
        x = pad_x + c * cell_w + cell_w // 2
        y = pad_y + r * cell_h + cell_h // 2
        positions[nid] = (x, y)

    img = Image.new("RGB", (img_w, img_h), "white")
    draw = ImageDraw.Draw(img)

    try:
        font = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 10)
        font_small = ImageFont.truetype("/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf", 8)
    except Exception:
        font = ImageFont.load_default()
        font_small = font

    for src, dst, label in all_edges:
        if src in positions and dst in positions:
            sx, sy = positions[src]
            dx, dy = positions[dst]
            draw.line([(sx, sy), (dx, dy)], fill="#666666", width=1)
            if label:
                mx, my = (sx + dx) // 2, (sy + dy) // 2
                draw.text((mx, my - 8), label, fill="#333333", font=font_small)

    for nid, style in node_styles.items():
        x, y = positions.get(nid, (0, 0))
        r = 28
        fill = style.get("fillcolor", "white")
        draw.ellipse([(x - r, y - r), (x + r, y + r)], fill=fill, outline="#333333")
        label = style["label"]
        bbox = draw.textbbox((0, 0), label, font=font_small)
        tw, th = bbox[2] - bbox[0], bbox[3] - bbox[1]
        draw.text((x - tw // 2, y - th // 2), label, fill=style.get("fontcolor", "black"), font=font_small)

    img.save(output_path)


if __name__ == "__main__":
    main()