"""Generate a Tableau Public 2026.3 packaged workbook (.twbx) and .twb from Phase 3 CSV outputs."""

from __future__ import annotations

import csv
import hashlib
import uuid
import xml.etree.ElementTree as ET
import zipfile
from dataclasses import dataclass
from pathlib import Path

from tableauhyperapi import (
    Connection,
    CreateMode,
    HyperProcess,
    Inserter,
    Nullability,
    SqlType,
    TableDefinition,
    TableName,
    Telemetry,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TABLEAU_DIR = PROJECT_ROOT / "output" / "tableau"
HYPER_DIR = TABLEAU_DIR / "hyper"

TABLEAU_PALETTE_6 = [
    "#4e79a7",
    "#f28e2b",
    "#e15759",
    "#76b7b2",
    "#59a14f",
    "#edc948",
]

SOURCE_TYPE_COLORS = {
    "FED": "#4e79a7",
    "NONFED": "#f28e2b",
    "INTERAGCY": "#59a14f",
}


@dataclass(frozen=True)
class ColSpec:
    name: str
    datatype: str  # string | integer | real
    role: str      # dimension | measure
    col_type: str  # nominal | ordinal | quantitative
    caption: str | None = None
    semantic_role: str | None = None
    default_format: str | None = None
    aggregation: str = "Sum"

    @property
    def remote_type(self) -> str:
        return {"string": "129", "integer": "20", "real": "5"}[self.datatype]


@dataclass(frozen=True)
class DatasourceSpec:
    key: str
    caption: str
    csv_filename: str
    columns: list[ColSpec]
    has_country_us: bool = False

    @property
    def ds_id(self) -> str:
        digest = hashlib.sha1(self.key.encode("utf-8")).hexdigest()[:24]
        return f"federated.{digest}"

    @property
    def conn_id(self) -> str:
        digest = hashlib.sha1(f"hyper:{self.key}".encode("utf-8")).hexdigest()[:24]
        return f"hyper.{digest}"

    @property
    def hyper_filename(self) -> str:
        return f"{self.key}.hyper"

    @property
    def object_id(self) -> str:
        obj_uuid = hashlib.md5(self.csv_filename.encode("utf-8")).hexdigest().upper()
        return f"Extract_{obj_uuid}"


DATASOURCES: dict[str, DatasourceSpec] = {
    "annual": DatasourceSpec(
        key="annual_trends",
        caption="Annual Wildfire Trends (1992-2015)",
        csv_filename="tableau_annual_trends.csv",
        columns=[
            ColSpec("FIRE_YEAR", "integer", "dimension", "ordinal", caption="Fire Year"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("mean_acres", "real", "measure", "quantitative", caption="Mean Acres"),
            ColSpec("median_acres", "real", "measure", "quantitative", caption="Median Acres"),
            ColSpec("large_fire_count", "integer", "measure", "quantitative", caption="Large Fires (>=300 ac)"),
            ColSpec("mean_containment_days", "real", "measure", "quantitative", caption="Mean Containment Days"),
        ],
    ),
    "state": DatasourceSpec(
        key="state_summary",
        caption="US State Wildfire Summary",
        csv_filename="tableau_state_summary.csv",
        has_country_us=True,
        columns=[
            ColSpec("STATE", "string", "dimension", "nominal", caption="State", semantic_role="[State].[Name]"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("mean_acres", "real", "measure", "quantitative", caption="Mean Acres"),
            ColSpec("large_fire_count", "integer", "measure", "quantitative", caption="Large Fires (>=300 ac)"),
            ColSpec("lightning_fires", "integer", "measure", "quantitative", caption="Lightning Fires"),
            ColSpec("arson_fires", "integer", "measure", "quantitative", caption="Arson Fires"),
            ColSpec("mean_containment_days", "real", "measure", "quantitative", caption="Mean Containment Days"),
        ],
    ),
    "county": DatasourceSpec(
        key="county_hotspots",
        caption="US County Wildfire Hotspots",
        csv_filename="tableau_county_hotspots.csv",
        has_country_us=True,
        columns=[
            ColSpec("STATE", "string", "dimension", "nominal", caption="State", semantic_role="[State].[Name]"),
            ColSpec("FIPS_CODE", "string", "dimension", "nominal", caption="FIPS Code"),
            ColSpec("FIPS_NAME", "string", "dimension", "nominal", caption="County Name"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("mean_acres", "real", "measure", "quantitative", caption="Mean Acres"),
            ColSpec("large_fire_count", "integer", "measure", "quantitative", caption="Large Fires (>=300 ac)"),
            ColSpec("centroid_lat", "real", "measure", "quantitative", caption="Centroid Latitude", semantic_role="[Geographical].[Latitude]", aggregation="Avg"),
            ColSpec("centroid_lon", "real", "measure", "quantitative", caption="Centroid Longitude", semantic_role="[Geographical].[Longitude]", aggregation="Avg"),
        ],
    ),
    "matrix": DatasourceSpec(
        key="seasonal_cause_matrix",
        caption="Seasonal, Cause & Ownership Matrix",
        csv_filename="tableau_seasonal_cause_matrix.csv",
        columns=[
            ColSpec("FIRE_YEAR", "integer", "dimension", "ordinal", caption="Fire Year"),
            ColSpec("SEASON", "string", "dimension", "nominal", caption="Season"),
            ColSpec("DISCOVERY_MONTH", "integer", "dimension", "ordinal", caption="Discovery Month"),
            ColSpec("STAT_CAUSE_DESCR", "string", "dimension", "nominal", caption="Wildfire Cause"),
            ColSpec("FIRE_SIZE_CLASS", "string", "dimension", "nominal", caption="Fire Size Class"),
            ColSpec("OWNER_DESCR", "string", "dimension", "nominal", caption="Land Owner"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("mean_containment_days", "real", "measure", "quantitative", caption="Mean Containment Days"),
        ],
    ),
    "agency": DatasourceSpec(
        key="agency_summary",
        caption="Reporting Agency Summary",
        csv_filename="tableau_agency_summary.csv",
        columns=[
            ColSpec("SOURCE_SYSTEM_TYPE", "string", "dimension", "nominal", caption="Source System Type"),
            ColSpec("NWCG_REPORTING_AGENCY", "string", "dimension", "nominal", caption="Reporting Agency"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("large_fire_count", "integer", "measure", "quantitative", caption="Large Fires (>=300 ac)"),
        ],
    ),
    "clusters": DatasourceSpec(
        key="cluster_profiles",
        caption="K-Means Cluster Profiles (k=6)",
        csv_filename="tableau_cluster_profiles.csv",
        columns=[
            ColSpec("cluster_id", "integer", "dimension", "nominal", caption="Cluster ID"),
            ColSpec("fire_count", "integer", "measure", "quantitative", caption="Fire Count"),
            ColSpec("mean_lat", "real", "measure", "quantitative", caption="Mean Latitude", aggregation="Avg"),
            ColSpec("mean_lon", "real", "measure", "quantitative", caption="Mean Longitude", aggregation="Avg"),
            ColSpec("mean_acres", "real", "measure", "quantitative", caption="Mean Acres", aggregation="Avg"),
            ColSpec("total_acres", "real", "measure", "quantitative", caption="Total Acres Burned", default_format="#,##0"),
            ColSpec("mean_doy", "real", "measure", "quantitative", caption="Mean Day of Year", aggregation="Avg"),
            ColSpec("large_fire_count", "integer", "measure", "quantitative", caption="Large Fires (>=300 ac)"),
        ],
    ),
    "geo_sample": DatasourceSpec(
        key="geo_sample_clusters",
        caption="Geo-Referenced Sample & Clusters (100k)",
        csv_filename="tableau_geo_sample_clusters.csv",
        has_country_us=True,
        columns=[
            ColSpec("FOD_ID", "integer", "dimension", "nominal", caption="FOD ID"),
            ColSpec("FIRE_YEAR", "integer", "dimension", "ordinal", caption="Fire Year"),
            ColSpec("STATE", "string", "dimension", "nominal", caption="State", semantic_role="[State].[Name]"),
            ColSpec("COUNTY", "string", "dimension", "nominal", caption="County"),
            ColSpec("STAT_CAUSE_DESCR", "string", "dimension", "nominal", caption="Wildfire Cause"),
            ColSpec("FIRE_SIZE", "real", "measure", "quantitative", caption="Fire Size (Acres)"),
            ColSpec("FIRE_SIZE_CLASS", "string", "dimension", "nominal", caption="Fire Size Class"),
            ColSpec("IS_LARGE_FIRE", "integer", "dimension", "nominal", caption="Is Large Fire"),
            ColSpec("OWNER_DESCR", "string", "dimension", "nominal", caption="Land Owner"),
            ColSpec("SEASON", "string", "dimension", "nominal", caption="Season"),
            ColSpec("LATITUDE", "real", "measure", "quantitative", caption="Latitude", semantic_role="[Geographical].[Latitude]", aggregation="Avg"),
            ColSpec("LONGITUDE", "real", "measure", "quantitative", caption="Longitude", semantic_role="[Geographical].[Longitude]", aggregation="Avg"),
            ColSpec("CONTAINMENT_DAYS", "real", "measure", "quantitative", caption="Containment Days", aggregation="Avg"),
            ColSpec("cluster_id", "integer", "dimension", "nominal", caption="Cluster ID"),
        ],
    ),
    "metrics": DatasourceSpec(
        key="model_metrics",
        caption="PySpark MLlib Model Benchmarks",
        csv_filename="tableau_model_metrics.csv",
        columns=[
            ColSpec("task", "string", "dimension", "nominal", caption="ML Task"),
            ColSpec("target", "string", "dimension", "nominal", caption="Target Variable"),
            ColSpec("model", "string", "dimension", "nominal", caption="Model"),
            ColSpec("primary_metric_name", "string", "dimension", "nominal", caption="Primary Metric Name"),
            ColSpec("primary_metric", "real", "measure", "quantitative", caption="Primary Metric", aggregation="Avg"),
            ColSpec("secondary_metric_name", "string", "dimension", "nominal", caption="Secondary Metric Name"),
            ColSpec("secondary_metric", "real", "measure", "quantitative", caption="Secondary Metric", aggregation="Avg"),
            ColSpec("extra_metric_1", "string", "dimension", "nominal", caption="Extra Metric 1"),
            ColSpec("extra_metric_2", "string", "dimension", "nominal", caption="Extra Metric 2"),
            ColSpec("train_seconds", "real", "measure", "quantitative", caption="Train Time (s)", aggregation="Avg"),
        ],
    ),
}


def _uid(seed: str) -> str:
    return "{" + str(uuid.uuid5(uuid.NAMESPACE_DNS, f"st7082cem-wildfires:{seed}")).upper() + "}"


def _sql_type(datatype: str) -> SqlType:
    return {
        "string": SqlType.text(),
        "integer": SqlType.big_int(),
        "real": SqlType.double(),
    }[datatype]


def _parse_cell(raw: str, datatype: str) -> int | float | str | None:
    if raw == "":
        return None
    if datatype == "integer":
        return int(float(raw))
    if datatype == "real":
        return float(raw)
    return raw


def build_hyper_extracts() -> dict[str, Path]:
    """Convert all Phase 3 CSV files into Tableau .hyper extract databases."""
    HYPER_DIR.mkdir(parents=True, exist_ok=True)
    built: dict[str, Path] = {}
    with HyperProcess(telemetry=Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU) as hyper:
        for ds in DATASOURCES.values():
            csv_path = TABLEAU_DIR / ds.csv_filename
            if not csv_path.exists():
                raise FileNotFoundError(f"Missing Tableau CSV: {csv_path}")
            hyper_path = HYPER_DIR / ds.hyper_filename
            if hyper_path.exists():
                hyper_path.unlink()

            tdef = TableDefinition(
                table_name=TableName("Extract", "Extract"),
                columns=[
                    TableDefinition.Column(c.name, _sql_type(c.datatype), Nullability.NULLABLE)
                    for c in ds.columns
                ],
            )
            with csv_path.open("r", encoding="utf-8", newline="") as f:
                reader = csv.DictReader(f)
                rows = [
                    tuple(_parse_cell(row.get(c.name, ""), c.datatype) for c in ds.columns)
                    for row in reader
                ]

            with Connection(
                endpoint=hyper.endpoint,
                database=str(hyper_path),
                create_mode=CreateMode.CREATE_AND_REPLACE,
            ) as conn:
                conn.catalog.create_schema("Extract")
                conn.catalog.create_table(tdef)
                with Inserter(conn, tdef) as inserter:
                    inserter.add_rows(rows)
                    inserter.execute()
            built[ds.key] = hyper_path
    return built


def _build_datasource_xml(ds: DatasourceSpec, hyper_prefix: str) -> ET.Element:
    hyper_dbname = f"{hyper_prefix}/{ds.hyper_filename}"
    el = ET.Element("datasource", caption=ds.caption, inline="true", name=ds.ds_id, version="18.1")
    conn = ET.SubElement(el, "connection", {"class": "federated"})
    named_conns = ET.SubElement(conn, "named-connections")
    nc = ET.SubElement(named_conns, "named-connection", caption=ds.key, name=ds.conn_id)
    ET.SubElement(
        nc,
        "connection",
        {
            "access_mode": "readonly",
            "class": "hyper",
            "dbname": hyper_dbname,
            "default-settings": "yes",
            "schema": "Extract",
            "sslmode": "",
            "tablename": "Extract",
            "username": "tableau_internal_user",
        },
    )

    ET.SubElement(conn, "relation", connection=ds.conn_id, name="Extract", table="[Extract].[Extract]", type="table")

    meta_recs = ET.SubElement(conn, "metadata-records")
    for idx, c in enumerate(ds.columns):
        rec = ET.SubElement(meta_recs, "metadata-record", {"class": "column"})
        ET.SubElement(rec, "remote-name").text = c.name
        ET.SubElement(rec, "remote-type").text = c.remote_type
        ET.SubElement(rec, "local-name").text = f"[{c.name}]"
        ET.SubElement(rec, "parent-name").text = "[Extract]"
        ET.SubElement(rec, "remote-alias").text = c.name
        ET.SubElement(rec, "ordinal").text = str(idx)
        ET.SubElement(rec, "local-type").text = c.datatype
        ET.SubElement(rec, "aggregation").text = "Count" if c.datatype == "string" else c.aggregation
        ET.SubElement(rec, "contains-null").text = "true"
        ET.SubElement(rec, "object-id").text = f"[{ds.object_id}]"

    ET.SubElement(el, "aliases", enabled="yes")
    for c in ds.columns:
        c_attrs = {"datatype": c.datatype, "name": f"[{c.name}]", "role": c.role, "type": c.col_type}
        if c.caption:
            c_attrs["caption"] = c.caption
        if c.semantic_role:
            c_attrs["semantic-role"] = c.semantic_role
        if c.default_format:
            c_attrs["default-format"] = c.default_format
        if c.role == "measure" and c.aggregation != "Sum":
            c_attrs["aggregation"] = c.aggregation
        ET.SubElement(el, "column", c_attrs)

    if ds.key == "model_metrics":
        calc = ET.SubElement(
            el,
            "column",
            caption="Task & Model",
            datatype="string",
            name="[Calculation_TaskModel]",
            role="dimension",
            type="nominal",
        )
        ET.SubElement(calc, "calculation", {"class": "tableau", "formula": '[task] + " | " + [model]'})

    ET.SubElement(
        el,
        "column",
        caption="Extract",
        datatype="table",
        name=f"[__tableau_internal_object_id__].[{ds.object_id}]",
        role="measure",
        type="quantitative",
    )

    ET.SubElement(el, "layout", {"dim-ordering": "alphabetic", "measure-ordering": "alphabetic", "show-structure": "true"})

    if ds.key == "cluster_profiles" or ds.key == "geo_sample_clusters":
        style = ET.SubElement(el, "style")
        sr = ET.SubElement(style, "style-rule", element="mark")
        enc = ET.SubElement(sr, "encoding", attr="color", field="[none:cluster_id:nk]", type="palette")
        for cid, hex_col in enumerate(TABLEAU_PALETTE_6):
            m = ET.SubElement(enc, "map", to=hex_col)
            ET.SubElement(m, "bucket").text = str(cid)
    elif ds.key == "agency_summary":
        style = ET.SubElement(el, "style")
        sr = ET.SubElement(style, "style-rule", element="mark")
        enc = ET.SubElement(sr, "encoding", attr="color", field="[none:SOURCE_SYSTEM_TYPE:nk]", type="palette")
        for stype, hex_col in SOURCE_TYPE_COLORS.items():
            m = ET.SubElement(enc, "map", to=hex_col)
            ET.SubElement(m, "bucket").text = f'"{stype}"'

    if ds.has_country_us:
        sv = ET.SubElement(el, "semantic-values")
        ET.SubElement(sv, "semantic-value", key="[Country].[Name]", value='"United States"')

    og = ET.SubElement(el, "object-graph")
    objs = ET.SubElement(og, "objects")
    obj = ET.SubElement(objs, "object", caption="Extract", id=ds.object_id)
    props = ET.SubElement(obj, "properties", context="")
    ET.SubElement(props, "relation", connection=ds.conn_id, name="Extract", table="[Extract].[Extract]", type="table")
    ET.SubElement(og, "relationships")
    return el


def _col_instance_name(col: ColSpec, deriv: str | None = None) -> tuple[str, str, str]:
    if col.role == "dimension":
        if deriv == "Attribute":
            suffix = {"nominal": "nk", "ordinal": "ok", "quantitative": "qk"}[col.col_type]
            return f"[attr:{col.name}:{suffix}]", "Attribute", col.col_type
        if deriv == "Quant":
            return f"[none:{col.name}:qk]", "None", "quantitative"
        suffix = {"nominal": "nk", "ordinal": "ok", "quantitative": "qk"}[col.col_type]
        return f"[none:{col.name}:{suffix}]", "None", col.col_type
    agg = deriv or col.aggregation
    prefix = {"Sum": "sum", "Avg": "avg", "Count": "cnt"}[agg]
    return f"[{prefix}:{col.name}:qk]", agg, "quantitative"


def _add_dependencies(
    view: ET.Element,
    ds: DatasourceSpec,
    refs: list[tuple[str, str | None]],
    *,
    is_map: bool = False,
) -> dict[str, str]:
    """Attach datasource, optional mapsources, and datasource-dependencies; return {col_name: full_instance_ref}."""
    ds_el = ET.SubElement(view, "datasources")
    ET.SubElement(ds_el, "datasource", caption=ds.caption, name=ds.ds_id)
    if is_map:
        ms = ET.SubElement(view, "mapsources")
        ET.SubElement(ms, "mapsource", name="Tableau")
    deps = ET.SubElement(view, "datasource-dependencies", datasource=ds.ds_id)

    col_lookup = {c.name: c for c in ds.columns}
    seen_cols: set[str] = set()
    seen_inst: set[str] = set()
    mapping: dict[str, str] = {}

    for col_name, deriv in refs:
        if col_name == "Calculation_TaskModel":
            if col_name not in seen_cols:
                seen_cols.add(col_name)
                calc_el = ET.SubElement(deps, "column", caption="Task & Model", datatype="string", name="[Calculation_TaskModel]", role="dimension", type="nominal")
                ET.SubElement(calc_el, "calculation", {"class": "tableau", "formula": '[task] + " | " + [model]'})
            inst_name = "[none:Calculation_TaskModel:nk]"
            key = f"{col_name}:None"
            if key not in seen_inst:
                seen_inst.add(key)
                ET.SubElement(deps, "column-instance", column="[Calculation_TaskModel]", derivation="None", name=inst_name, pivot="key", type="nominal")
            mapping[col_name] = f"[{ds.ds_id}].{inst_name}"
            continue

        c = col_lookup[col_name]
        if col_name not in seen_cols:
            seen_cols.add(col_name)
            attrs = {"datatype": c.datatype, "name": f"[{c.name}]", "role": c.role, "type": c.col_type}
            if c.caption:
                attrs["caption"] = c.caption
            if c.semantic_role:
                attrs["semantic-role"] = c.semantic_role
            if c.default_format:
                attrs["default-format"] = c.default_format
            ET.SubElement(deps, "column", attrs)

        inst_name, use_deriv, inst_type = _col_instance_name(c, deriv)
        key = f"{col_name}:{use_deriv}"
        if key not in seen_inst:
            seen_inst.add(key)
            ET.SubElement(deps, "column-instance", column=f"[{c.name}]", derivation=use_deriv, name=inst_name, pivot="key", type=inst_type)
        mapping[key] = f"[{ds.ds_id}].{inst_name}"
        if col_name not in mapping:
            mapping[col_name] = f"[{ds.ds_id}].{inst_name}"
    return mapping


def _build_worksheet(
    name: str,
    title_text: str,
    ds: DatasourceSpec,
    refs: list[tuple[str, str | None]],
    rows_expr: str,
    cols_expr: str,
    mark: str,
    encodings: list[tuple[str, str]],
    *,
    is_map: bool = False,
    show_labels: bool = False,
    trendline: bool = False,
    sort_spec: tuple[str, str, str] | None = None,
    color_palette: tuple[str, str] | None = None,
    washout: str = "0.65",
    map_bounds: tuple[str, str, str, str] | None = None,
    mark_size: str | None = None,
) -> ET.Element:
    ws = ET.Element("worksheet", name=name)
    lo = ET.SubElement(ws, "layout-options")
    title = ET.SubElement(lo, "title")
    ft = ET.SubElement(title, "formatted-text")
    ET.SubElement(ft, "run", bold="true", fontalignment="0", fontcolor="#111111", fontsize="11").text = title_text

    tbl = ET.SubElement(ws, "table")
    view = ET.SubElement(tbl, "view")
    mapping = _add_dependencies(view, ds, refs, is_map=is_map)

    if sort_spec is not None:
        dim_col, meas_col, shelf = sort_spec
        sorts = ET.SubElement(view, "shelf-sorts")
        ET.SubElement(
            sorts,
            "shelf-sort-v2",
            {
                "dimension-to-sort": mapping[dim_col],
                "direction": "DESC",
                "is-on-innermost-dimension": "true",
                "measure-to-sort-by": mapping[meas_col],
                "shelf": shelf,
            },
        )

    ET.SubElement(view, "aggregation", value="true")
    style = ET.SubElement(tbl, "style")
    if is_map:
        sr_map = ET.SubElement(style, "style-rule", element="map")
        ET.SubElement(sr_map, "format", attr="washout", value=washout)
        if map_bounds is not None:
            min_x, max_x, min_y, max_y = map_bounds
            sr_ax = ET.SubElement(style, "style-rule", element="axis")
            ET.SubElement(sr_ax, "encoding", {"attr": "space", "class": "0", "field": f"[{ds.ds_id}].[Longitude (generated)]", "field-type": "quantitative", "max": max_x, "min": min_x, "projection": "EPSG:3857", "range-type": "fixed", "scope": "cols", "type": "space"})
            ET.SubElement(sr_ax, "encoding", {"attr": "space", "class": "0", "field": f"[{ds.ds_id}].[Latitude (generated)]", "field-type": "quantitative", "max": max_y, "min": min_y, "projection": "EPSG:3857", "range-type": "fixed", "scope": "rows", "type": "space"})

    if color_palette is not None:
        col_key, palette_name = color_palette
        sr_m = ET.SubElement(style, "style-rule", element="mark")
        ET.SubElement(sr_m, "encoding", attr="color", field=mapping[col_key], palette=palette_name, type="interpolated")

    panes = ET.SubElement(tbl, "panes")
    pane = ET.SubElement(panes, "pane", {"selection-relaxation-option": "selection-relaxation-allow"})
    pv = ET.SubElement(pane, "view")
    ET.SubElement(pv, "breakdown", value="auto")
    ET.SubElement(pane, "mark", {"class": mark})
    if encodings:
        enc_el = ET.SubElement(pane, "encodings")
        for tag, col_key in encodings:
            ET.SubElement(enc_el, tag, column=mapping[col_key])

    if trendline:
        ET.SubElement(
            pane,
            "trendline",
            {
                "enable-confidence-bands": "false",
                "enable-instant-analytics": "true",
                "enabled": "true",
                "exclude-color": "false",
                "exclude-intercept": "false",
                "fit": "linear",
            },
        )

    if show_labels or mark_size is not None:
        pstyle = ET.SubElement(pane, "style")
        sr = ET.SubElement(pstyle, "style-rule", element="mark")
        if show_labels:
            ET.SubElement(sr, "format", attr="mark-labels-show", value="true")
            ET.SubElement(sr, "format", attr="mark-labels-cull", value="true")
        if mark_size is not None:
            ET.SubElement(sr, "format", attr="size", value=mark_size)

    ET.SubElement(tbl, "rows").text = rows_expr.format(ds=ds.ds_id, **mapping)
    ET.SubElement(tbl, "cols").text = cols_expr.format(ds=ds.ds_id, **mapping)
    ET.SubElement(ws, "simple-id", uuid=_uid(f"ws:{name}"))
    return ws


def _build_dashboard(name: str, title_text: str, sheet_names: list[str], note_text: str) -> ET.Element:
    db = ET.Element("dashboard", {"enable-sort-zone-taborder": "true", "name": name})
    lo = ET.SubElement(db, "layout-options")
    title = ET.SubElement(lo, "title")
    ft = ET.SubElement(title, "formatted-text")
    ET.SubElement(ft, "run", bold="true", fontalignment="1", fontcolor="#111111", fontsize="15").text = title_text
    ET.SubElement(db, "style")
    ET.SubElement(db, "size", {"sizing-mode": "automatic"})

    zones = ET.SubElement(db, "zones")
    root_z = ET.SubElement(zones, "zone", {"h": "100000", "id": "1", "type-v2": "layout-basic", "w": "100000", "x": "0", "y": "0"})
    vert = ET.SubElement(root_z, "zone", {"h": "98000", "id": "2", "param": "vert", "type-v2": "layout-flow", "w": "98400", "x": "800", "y": "1000"})
    ET.SubElement(vert, "zone", {"h": "5000", "id": "3", "type-v2": "title", "w": "98400", "x": "800", "y": "1000"})

    # Arrange sheets in clean 2x2 grid or 3-panel layout
    grid = ET.SubElement(vert, "zone", {"h": "89000", "id": "4", "type-v2": "layout-basic", "w": "98400", "x": "800", "y": "6000"})
    zid = 10
    if len(sheet_names) == 4:
        coords = [
            (44500, 49200, 800, 6000),
            (44500, 49200, 50000, 6000),
            (44500, 49200, 800, 50500),
            (44500, 49200, 50000, 50500),
        ]
    else:
        coords = [
            (46000, 49200, 800, 6000),
            (46000, 49200, 50000, 6000),
            (43000, 98400, 800, 52000),
        ]
    for sname, (h, w, x, y) in zip(sheet_names, coords):
        z = ET.SubElement(grid, "zone", {"h": str(h), "id": str(zid), "name": sname, "w": str(w), "x": str(x), "y": str(y)})
        zs = ET.SubElement(z, "zone-style")
        ET.SubElement(zs, "format", attr="border-color", value="#d0d0d0")
        ET.SubElement(zs, "format", attr="border-style", value="solid")
        ET.SubElement(zs, "format", attr="border-width", value="1")
        ET.SubElement(zs, "format", attr="margin", value="4")
        zid += 1

    footer = ET.SubElement(vert, "zone", {"h": "4000", "id": "99", "type-v2": "text", "w": "98400", "x": "800", "y": "95000"})
    fft = ET.SubElement(footer, "formatted-text")
    ET.SubElement(fft, "run", fontsize="9", fontcolor="#333333").text = note_text

    ET.SubElement(db, "simple-id", uuid=_uid(f"db:{name}"))
    return db


def _build_windows(sheet_names: list[str], dashboards: list[tuple[str, list[str]]]) -> ET.Element:
    wins = ET.Element("windows", {"source-height": "30"})
    for sname in sheet_names:
        w = ET.SubElement(wins, "window", {"class": "worksheet", "name": sname})
        cards = ET.SubElement(w, "cards")
        left = ET.SubElement(cards, "edge", name="left")
        strip_l = ET.SubElement(left, "strip", size="160")
        for ctype in ("pages", "filters", "marks"):
            ET.SubElement(strip_l, "card", type=ctype)
        top = ET.SubElement(cards, "edge", name="top")
        for ctype in ("columns", "rows"):
            st = ET.SubElement(top, "strip", size="2147483647")
            ET.SubElement(st, "card", type=ctype)
        st_t = ET.SubElement(top, "strip", size="31")
        ET.SubElement(st_t, "card", type="title")
        ET.SubElement(w, "simple-id", uuid=_uid(f"win_ws:{sname}"))

    for idx, (dname, db_sheets) in enumerate(dashboards):
        attrs = {"class": "dashboard", "name": dname}
        if idx == 0:
            attrs["maximized"] = "true"
        w = ET.SubElement(wins, "window", attrs)
        vps = ET.SubElement(w, "viewpoints")
        for sname in db_sheets:
            vp = ET.SubElement(vps, "viewpoint", name=sname)
            if sname != "Top States by Burned Acres":
                ET.SubElement(vp, "zoom", type="entire-view")
        ET.SubElement(w, "active", id="-1")
        ET.SubElement(w, "simple-id", uuid=_uid(f"win_db:{dname}"))
    return wins


def create_workbook_tree(data_directory: str) -> ET.Element:
    wb = ET.Element(
        "workbook",
        {
            "xmlns:user": "http://www.tableausoftware.com/xml/user",
            "original-version": "18.1",
            "source-build": "2026.3.0 (20263.26.1116.2056)",
            "source-platform": "win",
            "version": "18.1",
        },
    )
    manifest = ET.SubElement(wb, "document-format-change-manifest")
    for tag in (
        "AccessibleZoneTabOrder",
        "AnimationOnByDefault",
        "IntuitiveSorting",
        "IntuitiveSorting_SP2",
        "MapboxVectorStylesAndLayers",
        "MarkAnimation",
        "ObjectModelEncapsulateLegacy",
        "ObjectModelTableType",
        "SchemaViewerObjectModel",
        "SheetIdentifierTracking",
        "SortTagCleanup",
        "WindowsPersistSimpleIdentifiers",
        "ZoneBackgroundTransparency",
    ):
        ET.SubElement(manifest, tag)

    prefs = ET.SubElement(wb, "preferences")
    ET.SubElement(prefs, "preference", name="ui.encoding.shelf.height", value="24")
    ET.SubElement(prefs, "preference", name="ui.shelf.height", value="26")

    ds_parent = ET.SubElement(wb, "datasources")
    for ds in DATASOURCES.values():
        ds_parent.append(_build_datasource_xml(ds, hyper_prefix=data_directory))

    ms = ET.SubElement(wb, "mapsources")
    ET.SubElement(ms, "mapsource", name="Tableau")

    ws_parent = ET.SubElement(wb, "worksheets")
    worksheets = [
        _build_worksheet(
            "US Wildfire Map (States)",
            "US Wildfire Burned Acres by State (1992–2015)",
            DATASOURCES["state"],
            [("STATE", None), ("total_acres", "Sum"), ("fire_count", "Sum"), ("large_fire_count", "Sum")],
            "[{ds}].[Latitude (generated)]",
            "[{ds}].[Longitude (generated)]",
            "Circle",
            [("color", "total_acres"), ("size", "fire_count"), ("lod", "STATE"), ("tooltip", "large_fire_count")],
            is_map=True,
            color_palette=("total_acres", "orange_gold_10_0"),
            map_bounds=("-14500000", "-7200000", "2600000", "9800000"),
        ),
        _build_worksheet(
            "Top States by Burned Acres",
            "State Ranking by Total Burned Acres",
            DATASOURCES["state"],
            [("STATE", None), ("total_acres", "Sum"), ("fire_count", "Sum")],
            "[{ds}].[none:STATE:nk]",
            "[{ds}].[sum:total_acres:qk]",
            "Bar",
            [("color", "total_acres"), ("text", "total_acres"), ("tooltip", "fire_count")],
            show_labels=True,
            sort_spec=("STATE", "total_acres", "rows"),
            color_palette=("total_acres", "orange_gold_10_0"),
        ),
        _build_worksheet(
            "Annual Acres Burned",
            "Annual Burned Acres Across US (1992–2015)",
            DATASOURCES["annual"],
            [("FIRE_YEAR", "Quant"), ("total_acres", "Sum"), ("fire_count", "Sum")],
            "[{ds}].[sum:total_acres:qk]",
            "[{ds}].[none:FIRE_YEAR:qk]",
            "Line",
            [("tooltip", "fire_count")],
            trendline=True,
        ),
        _build_worksheet(
            "Annual Fire Count",
            "Annual Wildfire Incident Count (Peak in 2006)",
            DATASOURCES["annual"],
            [("FIRE_YEAR", None), ("fire_count", "Sum"), ("large_fire_count", "Sum")],
            "[{ds}].[sum:fire_count:qk]",
            "[{ds}].[none:FIRE_YEAR:ok]",
            "Bar",
            [("color", "large_fire_count")],
            color_palette=("large_fire_count", "red_gold_10_0"),
        ),
        _build_worksheet(
            "County Burned Hotspots",
            "County-Level Wildfire Hotspots (2,798 Counties)",
            DATASOURCES["county"],
            [("STATE", None), ("FIPS_NAME", None), ("centroid_lat", "Avg"), ("centroid_lon", "Avg"), ("total_acres", "Sum"), ("fire_count", "Sum")],
            "[{ds}].[avg:centroid_lat:qk]",
            "[{ds}].[avg:centroid_lon:qk]",
            "Circle",
            [("color", "total_acres"), ("size", "total_acres"), ("lod", "STATE"), ("lod", "FIPS_NAME"), ("tooltip", "fire_count")],
            is_map=True,
            color_palette=("total_acres", "orange_gold_10_0"),
            map_bounds=("-14500000", "-7200000", "2600000", "9800000"),
        ),
        _build_worksheet(
            "Causes by Burned Acres",
            "Statistical Wildfire Causes by Burned Acres",
            DATASOURCES["matrix"],
            [("STAT_CAUSE_DESCR", None), ("total_acres", "Sum"), ("fire_count", "Sum")],
            "[{ds}].[none:STAT_CAUSE_DESCR:nk]",
            "[{ds}].[sum:total_acres:qk]",
            "Bar",
            [("color", "fire_count"), ("text", "total_acres")],
            show_labels=True,
            sort_spec=("STAT_CAUSE_DESCR", "total_acres", "rows"),
            color_palette=("fire_count", "blue_teal_10_0"),
        ),
        _build_worksheet(
            "Cause by Season Heatmap",
            "Seasonal Wildfire Count Matrix by Cause",
            DATASOURCES["matrix"],
            [("SEASON", None), ("STAT_CAUSE_DESCR", None), ("fire_count", "Sum")],
            "[{ds}].[none:STAT_CAUSE_DESCR:nk]",
            "[{ds}].[none:SEASON:nk]",
            "Square",
            [("color", "fire_count"), ("text", "fire_count")],
            show_labels=True,
            color_palette=("fire_count", "orange_gold_10_0"),
        ),
        _build_worksheet(
            "Ownership & Size Class Matrix",
            "Burned Acres by Land Ownership & Size Class (A–G)",
            DATASOURCES["matrix"],
            [("OWNER_DESCR", None), ("FIRE_SIZE_CLASS", None), ("total_acres", "Sum")],
            "[{ds}].[none:OWNER_DESCR:nk]",
            "[{ds}].[none:FIRE_SIZE_CLASS:nk]",
            "Square",
            [("color", "total_acres"), ("text", "total_acres")],
            show_labels=True,
            color_palette=("total_acres", "red_gold_10_0"),
        ),
        _build_worksheet(
            "Reporting Agency Breakdown",
            "Total Acres by Reporting Agency & Source System",
            DATASOURCES["agency"],
            [("NWCG_REPORTING_AGENCY", None), ("SOURCE_SYSTEM_TYPE", None), ("total_acres", "Sum"), ("fire_count", "Sum")],
            "[{ds}].[none:NWCG_REPORTING_AGENCY:nk]",
            "[{ds}].[sum:total_acres:qk]",
            "Bar",
            [("color", "SOURCE_SYSTEM_TYPE"), ("text", "total_acres"), ("tooltip", "fire_count")],
            show_labels=True,
            sort_spec=("NWCG_REPORTING_AGENCY", "total_acres", "rows"),
        ),
        _build_worksheet(
            "K-Means Regimes Map (k=6)",
            "K-Means Wildfire Regimes Spatial Distribution (100k Sample)",
            DATASOURCES["geo_sample"],
            [("LATITUDE", "Avg"), ("LONGITUDE", "Avg"), ("cluster_id", None), ("FOD_ID", None), ("FIRE_SIZE", "Sum"), ("STATE", "Attribute")],
            "[{ds}].[avg:LATITUDE:qk]",
            "[{ds}].[avg:LONGITUDE:qk]",
            "Circle",
            [("color", "cluster_id"), ("lod", "FOD_ID"), ("tooltip", "STATE"), ("tooltip", "FIRE_SIZE")],
            is_map=True,
            map_bounds=("-14500000", "-7200000", "2600000", "9800000"),
            mark_size="0.22",
        ),
        _build_worksheet(
            "Cluster Profiles (k=6)",
            "Burned Acres by K-Means Cluster (Cluster 0 = 97.1% of Acres)",
            DATASOURCES["clusters"],
            [("cluster_id", None), ("total_acres", "Sum"), ("fire_count", "Sum"), ("mean_acres", "Avg")],
            "[{ds}].[none:cluster_id:nk]",
            "[{ds}].[sum:total_acres:qk]",
            "Bar",
            [("color", "cluster_id"), ("text", "total_acres"), ("tooltip", "fire_count"), ("tooltip", "mean_acres")],
            show_labels=True,
            sort_spec=("cluster_id", "total_acres", "rows"),
        ),
        _build_worksheet(
            "MLlib Model Benchmarks",
            "PySpark MLlib Evaluation Across Classification, Regression & Clustering",
            DATASOURCES["metrics"],
            [("task", None), ("model", None), ("primary_metric", "Avg"), ("primary_metric_name", "Attribute"), ("secondary_metric", "Avg"), ("train_seconds", "Avg")],
            "([{ds}].[none:task:nk] / [{ds}].[none:model:nk])",
            "[{ds}].[avg:primary_metric:qk]",
            "Bar",
            [("color", "task"), ("text", "primary_metric"), ("tooltip", "primary_metric_name"), ("tooltip", "secondary_metric"), ("tooltip", "train_seconds")],
            show_labels=True,
        ),
    ]
    for ws in worksheets:
        ws_parent.append(ws)

    dashboards_spec = [
        (
            "1. Spatiotemporal Overview",
            "US WILDFIRES (1992–2015) | SPATIOTEMPORAL OVERVIEW (1.88M RECORDS, 140.1M ACRES)",
            ["US Wildfire Map (States)", "Top States by Burned Acres", "Annual Acres Burned", "Annual Fire Count"],
            "Source: 1.88 Million US Wildfires (FPA FOD, USDA Forest Service DOI 10.2737/RDS-2013-0009.4), processed in Apache PySpark 4.3.0.",
        ),
        (
            "2. Causes & Jurisdiction",
            "US WILDFIRES | IGNITION CAUSES, SEASONALITY, LAND OWNERSHIP & REPORTING AGENCIES",
            ["Causes by Burned Acres", "Cause by Season Heatmap", "Ownership & Size Class Matrix", "Reporting Agency Breakdown"],
            "Source: FPA FOD Fires table (38/39 columns retained), aggregated in Spark SQL and visualized exclusively in Tableau Public 2026.3.",
        ),
        (
            "3. MLlib Regimes & Models",
            "PYSPARK MLLIB | K-MEANS WILDFIRE REGIMES (k=6) & PREDICTIVE MODEL BENCHMARKS",
            ["K-Means Regimes Map (k=6)", "Cluster Profiles (k=6)", "MLlib Model Benchmarks"],
            "Note: Cluster 0 (151,751 fires; 8.1%) accounts for 136.00M acres (97.1% of burned area). GBT achieved top AUC (0.8259) and lowest RMSE (1.2201).",
        ),
    ]
    db_parent = ET.SubElement(wb, "dashboards")
    for dname, dtitle, dsheets, dnote in dashboards_spec:
        db_parent.append(_build_dashboard(dname, dtitle, dsheets, dnote))

    sheet_names = [ws.attrib["name"] for ws in worksheets]
    wb.append(_build_windows(sheet_names, [(dname, dsheets) for dname, _, dsheets, _ in dashboards_spec]))
    return wb


def write_workbooks() -> tuple[Path, Path]:
    hyper_files = build_hyper_extracts()
    twb_path = TABLEAU_DIR / "US_Wildfires_Analytics.twb"
    twbx_path = TABLEAU_DIR / "US_Wildfires_Analytics.twbx"

    # Standalone .twb pointing at output/tableau/hyper/*.hyper
    wb_standalone = create_workbook_tree("hyper")
    ET.indent(wb_standalone, space="  ")
    twb_xml_standalone = '<?xml version="1.0" encoding="utf-8"?>\n' + ET.tostring(wb_standalone, encoding="unicode")
    twb_path.write_text(twb_xml_standalone, encoding="utf-8")

    # Packaged .twbx referencing Data/*.hyper inside the archive
    wb_packaged = create_workbook_tree("Data")
    ET.indent(wb_packaged, space="  ")
    twb_xml_packaged = '<?xml version="1.0" encoding="utf-8"?>\n' + ET.tostring(wb_packaged, encoding="unicode")

    with zipfile.ZipFile(twbx_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("US_Wildfires_Analytics.twb", twb_xml_packaged.encode("utf-8"))
        for ds in DATASOURCES.values():
            zf.write(hyper_files[ds.key], arcname=f"Data/{ds.hyper_filename}")

    return twb_path, twbx_path


if __name__ == "__main__":
    twb, twbx = write_workbooks()
    print(f"Wrote {twb} ({twb.stat().st_size:,} bytes)")
    print(f"Wrote {twbx} ({twbx.stat().st_size:,} bytes)")
