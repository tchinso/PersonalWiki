//! Parsing and renderer-independent layout for Markdown ```flow, ```pie and ```xy fences.
//!
//! The browser renderer turns the resulting primitives into SVG and the desktop
//! renderer paints the same primitives with egui.

use std::collections::VecDeque;
use std::f64::consts::{FRAC_PI_2, TAU};
use std::fmt;

/// Font size at which `measure_text` reports a width. Layout scales that
/// measurement to the font size of every text primitive.
pub const MEASURE_EM: f32 = 12.0;

const MAX_SOURCE_BYTES: usize = 16 * 1024;
const MAX_FIELD_CHARS: usize = 120;
const MAX_FLOW_NODES: usize = 32;
const MAX_FLOW_EDGES: usize = 48;
const MAX_PIE_ITEMS: usize = 24;
const MAX_XY_ROWS: usize = 64;
const MAX_XY_SERIES: usize = 12;

const CHART_PADDING: f32 = 10.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rgb {
    pub r: u8,
    pub g: u8,
    pub b: u8,
}

impl Rgb {
    const fn new(r: u8, g: u8, b: u8) -> Self {
        Self { r, g, b }
    }

    pub fn hex(self) -> String {
        format!("#{:02x}{:02x}{:02x}", self.r, self.g, self.b)
    }
}

const BACKGROUND: Rgb = Rgb::new(0xFF, 0xFA, 0xF0);
const OUTLINE: Rgb = Rgb::new(0xC8, 0xBA, 0xA5);
const AXIS: Rgb = Rgb::new(0x6A, 0x6A, 0x6A);
const TEXT: Rgb = Rgb::new(0x1A, 0x1A, 0x1A);
const PALETTE: [Rgb; 12] = [
    Rgb::new(0x00, 0x6D, 0x77),
    Rgb::new(0xC2, 0x41, 0x0C),
    Rgb::new(0x69, 0x41, 0xA5),
    Rgb::new(0x22, 0x63, 0x3A),
    Rgb::new(0xA6, 0x1B, 0x5B),
    Rgb::new(0x23, 0x58, 0xA8),
    Rgb::new(0x8A, 0x5A, 0x00),
    Rgb::new(0x00, 0x77, 0xA8),
    Rgb::new(0xA7, 0x3C, 0x36),
    Rgb::new(0x54, 0x50, 0xA1),
    Rgb::new(0x54, 0x6B, 0x16),
    Rgb::new(0x70, 0x4A, 0x36),
];

fn palette(index: usize) -> Rgb {
    PALETTE[index % PALETTE.len()]
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Point {
    pub x: f32,
    pub y: f32,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Stroke {
    pub color: Rgb,
    pub width: f32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextAlign {
    Left,
    Center,
    Right,
}

/// One drawing instruction. Coordinates are in chart space with the origin at
/// the top-left corner. Text `y` is the vertical centre of the line box.
#[derive(Clone, Debug, PartialEq)]
pub enum Primitive {
    Rect {
        x: f32,
        y: f32,
        width: f32,
        height: f32,
        radius: f32,
        fill: Option<Rgb>,
        stroke: Option<Stroke>,
    },
    Circle {
        center: Point,
        radius: f32,
        fill: Option<Rgb>,
        stroke: Option<Stroke>,
    },
    Polyline {
        points: Vec<Point>,
        stroke: Stroke,
    },
    Polygon {
        points: Vec<Point>,
        fill: Rgb,
    },
    /// A filled pie sector. Angles are radians, measured clockwise from the
    /// positive X axis in screen coordinates (the top of the circle is -PI/2).
    Sector {
        center: Point,
        radius: f32,
        start_angle: f32,
        end_angle: f32,
        fill: Rgb,
        stroke: Option<Stroke>,
    },
    Text {
        x: f32,
        y: f32,
        text: String,
        size: f32,
        color: Rgb,
        align: TextAlign,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChartLayout {
    pub width: f32,
    pub height: f32,
    pub primitives: Vec<Primitive>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChartError {
    pub line: Option<usize>,
    pub message: String,
}

impl ChartError {
    fn at(line: usize, message: impl Into<String>) -> Self {
        Self {
            line: Some(line),
            message: message.into(),
        }
    }

    fn block(message: impl Into<String>) -> Self {
        Self {
            line: None,
            message: message.into(),
        }
    }
}

impl fmt::Display for ChartError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.line {
            Some(line) => write!(formatter, "{}번째 줄: {}", line, self.message),
            None => formatter.write_str(&self.message),
        }
    }
}

impl std::error::Error for ChartError {}

#[derive(Clone, Debug, PartialEq)]
pub enum Chart {
    Flow(Flow),
    Pie(Pie),
    Xy(Xy),
}

impl Chart {
    /// Fence name and CSS modifier.
    pub fn style(&self) -> &'static str {
        match self {
            Self::Flow(_) => "flow",
            Self::Pie(_) => "pie",
            Self::Xy(_) => "xy",
        }
    }

    /// Korean title used as the SVG accessible name.
    pub fn title(&self) -> &'static str {
        match self {
            Self::Flow(_) => "흐름도",
            Self::Pie(_) => "파이 차트",
            Self::Xy(_) => "XY 차트",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Flow {
    /// Nodes in first-appearance order.
    pub nodes: Vec<String>,
    /// Edges in input order.
    pub edges: Vec<FlowEdge>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FlowEdge {
    pub from: usize,
    pub to: usize,
    pub label: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Pie {
    pub slices: Vec<PieSlice>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PieSlice {
    pub name: String,
    pub value: f64,
    /// Input token for non-zero values, `0` for zero.
    pub value_text: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Xy {
    pub x_label: String,
    pub categories: Vec<String>,
    pub series: Vec<Series>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Series {
    pub name: String,
    pub kind: SeriesKind,
    pub values: Vec<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeriesKind {
    Bar,
    Line,
}

/// Recognises a chart fence. Only an exact lower-case fence name (ignoring
/// surrounding whitespace) is a chart; every other fenced or indented code
/// block returns `None` and keeps the ordinary code rendering.
pub fn parse_fence(style: &str, info: &str, source: &str) -> Option<Result<Chart, ChartError>> {
    if style != "fenced" {
        return None;
    }
    let kind = match info.trim() {
        "flow" => "flow",
        "pie" => "pie",
        "xy" => "xy",
        _ => return None,
    };
    if source.len() > MAX_SOURCE_BYTES {
        return Some(Err(ChartError::block(
            "차트 본문이 너무 깁니다(최대 16 KiB).",
        )));
    }
    Some(match kind {
        "flow" => parse_flow(source).map(Chart::Flow),
        "pie" => parse_pie(source).map(Chart::Pie),
        _ => parse_xy(source).map(Chart::Xy),
    })
}

fn numbered_lines(source: &str) -> impl Iterator<Item = (usize, &str)> {
    source
        .split('\n')
        .enumerate()
        .map(|(index, line)| (index + 1, line.strip_suffix('\r').unwrap_or(line)))
}

fn check_field(text: &str, line: usize) -> Result<(), ChartError> {
    if text.chars().count() > MAX_FIELD_CHARS {
        Err(ChartError::at(
            line,
            "표시할 수 있는 글자 수(120자)를 넘었습니다.",
        ))
    } else {
        Ok(())
    }
}

fn parse_flow(source: &str) -> Result<Flow, ChartError> {
    let mut nodes: Vec<String> = Vec::new();
    let mut edges: Vec<FlowEdge> = Vec::new();
    for (number, raw) in numbered_lines(source) {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let arrows: Vec<usize> = line.match_indices("->").map(|(offset, _)| offset).collect();
        if arrows.len() != 1 {
            return Err(ChartError::at(
                number,
                "화살표(->)는 한 줄에 정확히 하나여야 합니다.",
            ));
        }
        let arrow = arrows[0];
        let target = line[arrow + 2..].trim();
        let (source_text, label) = if arrow > 0 && line.as_bytes()[arrow - 1] == b'-' {
            // The final two characters before the target are "-->" (the "--"
            // starts at arrow - 1). Everything before that must hold
            // "source --label".
            let before = &line[..arrow - 1];
            let Some(separator) = before.find("--") else {
                return Err(ChartError::at(
                    number,
                    "화살표 설명은 `--설명-->` 형식으로 적어 주세요.",
                ));
            };
            (&before[..separator], Some(&before[separator + 2..]))
        } else {
            (&line[..arrow], None)
        };
        let from = source_text.trim();
        if from.is_empty() {
            return Err(ChartError::at(number, "출발 노드를 적어 주세요."));
        }
        if target.is_empty() {
            return Err(ChartError::at(number, "도착 노드를 적어 주세요."));
        }
        check_field(from, number)?;
        check_field(target, number)?;
        let label = match label {
            Some(text) => {
                let text = text.trim();
                if text.is_empty() {
                    return Err(ChartError::at(number, "연결 설명이 비어 있습니다."));
                }
                check_field(text, number)?;
                Some(text.to_owned())
            }
            None => None,
        };
        let from = node_index(&mut nodes, from, number)?;
        let to = node_index(&mut nodes, target, number)?;
        if edges.len() >= MAX_FLOW_EDGES {
            return Err(ChartError::at(
                number,
                "흐름도 연결은 최대 48개까지 표시할 수 있습니다.",
            ));
        }
        edges.push(FlowEdge { from, to, label });
    }
    if edges.is_empty() {
        return Err(ChartError::block("흐름도에 연결이 없습니다."));
    }
    Ok(Flow { nodes, edges })
}

fn node_index(nodes: &mut Vec<String>, name: &str, line: usize) -> Result<usize, ChartError> {
    if let Some(index) = nodes.iter().position(|node| node == name) {
        return Ok(index);
    }
    if nodes.len() >= MAX_FLOW_NODES {
        return Err(ChartError::at(
            line,
            "흐름도 노드는 최대 32개까지 표시할 수 있습니다.",
        ));
    }
    nodes.push(name.to_owned());
    Ok(nodes.len() - 1)
}

fn parse_pie(source: &str) -> Result<Pie, ChartError> {
    let mut slices = Vec::new();
    for (number, raw) in numbered_lines(source) {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if slices.len() >= MAX_PIE_ITEMS {
            return Err(ChartError::at(
                number,
                "파이 차트 항목은 최대 24개까지 표시할 수 있습니다.",
            ));
        }
        let fields: Vec<&str> = line.split(',').collect();
        if fields.len() != 2 {
            return Err(ChartError::at(
                number,
                "쉼표로 구분한 `이름, 값` 두 필드가 필요합니다.",
            ));
        }
        let name = fields[0].trim();
        let value_text = fields[1].trim();
        if name.is_empty() {
            return Err(ChartError::at(number, "항목 이름을 적어 주세요."));
        }
        check_field(name, number)?;
        if value_text.is_empty() {
            return Err(ChartError::at(number, "값을 적어 주세요."));
        }
        let value = value_text
            .parse::<f64>()
            .map_err(|_| ChartError::at(number, "값이 숫자가 아닙니다."))?;
        if !value.is_finite() {
            return Err(ChartError::at(number, "값은 유한한 숫자여야 합니다."));
        }
        if value < 0.0 {
            return Err(ChartError::at(number, "값은 0 이상이어야 합니다."));
        }
        let value_text = if value == 0.0 {
            "0".to_owned()
        } else {
            value_text.to_owned()
        };
        slices.push(PieSlice {
            name: name.to_owned(),
            value,
            value_text,
        });
    }
    if slices.is_empty() {
        return Err(ChartError::block("파이 차트에 항목이 없습니다."));
    }
    if !slices.iter().any(|slice| slice.value > 0.0) {
        return Err(ChartError::block(
            "0보다 큰 항목이 하나 이상 있어야 합니다.",
        ));
    }
    Ok(Pie { slices })
}

fn parse_xy(source: &str) -> Result<Xy, ChartError> {
    let mut x_label: Option<String> = None;
    let mut series_names: Vec<String> = Vec::new();
    let mut series_kinds: Vec<SeriesKind> = Vec::new();
    let mut header_line = 0;
    let mut categories: Vec<String> = Vec::new();
    let mut values: Vec<Vec<f64>> = Vec::new();
    for (number, raw) in numbered_lines(source) {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let fields: Vec<&str> = line.split(',').map(str::trim).collect();
        if x_label.is_none() {
            header_line = number;
            let Some((x, series)) = fields.split_first() else {
                return Err(ChartError::at(
                    number,
                    "헤더에 X축 이름과 하나 이상의 계열 이름이 필요합니다.",
                ));
            };
            if x.is_empty() {
                return Err(ChartError::at(number, "X축 이름을 적어 주세요."));
            }
            check_field(x, number)?;
            if series.is_empty() {
                return Err(ChartError::at(
                    number,
                    "헤더에 X축 이름과 하나 이상의 계열 이름이 필요합니다.",
                ));
            }
            if series.len() > MAX_XY_SERIES {
                return Err(ChartError::at(
                    number,
                    "XY 계열은 최대 12개까지 표시할 수 있습니다.",
                ));
            }
            for field in series {
                let (kind, name) = if let Some(rest) = field.strip_prefix("l:") {
                    (SeriesKind::Line, rest.trim())
                } else {
                    (SeriesKind::Bar, field.trim())
                };
                if name.is_empty() {
                    return Err(ChartError::at(number, "계열 이름을 적어 주세요."));
                }
                check_field(name, number)?;
                series_names.push(name.to_owned());
                series_kinds.push(kind);
            }
            x_label = Some((*x).to_owned());
            continue;
        }
        if categories.len() >= MAX_XY_ROWS {
            return Err(ChartError::at(
                number,
                "XY 데이터 행은 최대 64개까지 표시할 수 있습니다.",
            ));
        }
        if fields.len() != series_names.len() + 1 {
            return Err(ChartError::at(
                number,
                "각 행의 열 수가 헤더와 일치하지 않습니다.",
            ));
        }
        let category = fields[0];
        if category.is_empty() {
            return Err(ChartError::at(number, "X값이 비어 있습니다."));
        }
        check_field(category, number)?;
        let mut row = Vec::with_capacity(series_names.len());
        for field in &fields[1..] {
            let value = field
                .parse::<f64>()
                .map_err(|_| ChartError::at(number, "Y값이 숫자가 아닙니다."))?;
            if !value.is_finite() {
                return Err(ChartError::at(number, "Y값은 유한한 숫자여야 합니다."));
            }
            row.push(value);
        }
        categories.push(category.to_owned());
        values.push(row);
    }
    let Some(x_label) = x_label else {
        return Err(ChartError::block(
            "XY 차트에 헤더와 하나 이상의 데이터 행이 필요합니다.",
        ));
    };
    if categories.is_empty() {
        return Err(ChartError::at(
            header_line,
            "하나 이상의 데이터 행이 필요합니다.",
        ));
    }
    let series = series_names
        .into_iter()
        .zip(series_kinds)
        .enumerate()
        .map(|(index, (name, kind))| Series {
            name,
            kind,
            values: values.iter().map(|row| row[index]).collect(),
        })
        .collect();
    Ok(Xy {
        x_label,
        categories,
        series,
    })
}

fn measure_width(measure: &mut dyn FnMut(&str) -> f32, text: &str, size: f32) -> f32 {
    measure(text).max(0.0) * size / MEASURE_EM
}

/// Lays a chart out into renderer-independent primitives. `measure_text`
/// returns the width of its argument at font size `MEASURE_EM`.
pub fn layout_chart(chart: &Chart, mut measure_text: impl FnMut(&str) -> f32) -> ChartLayout {
    let measure = &mut measure_text;
    let primitives = match chart {
        Chart::Flow(flow) => layout_flow(flow, measure),
        Chart::Pie(pie) => layout_pie(pie, measure),
        Chart::Xy(xy) => layout_xy(xy, measure),
    };
    finalize(primitives, measure)
}

fn finalize(primitives: Vec<Primitive>, measure: &mut dyn FnMut(&str) -> f32) -> ChartLayout {
    if primitives.is_empty() {
        return ChartLayout {
            width: 0.0,
            height: 0.0,
            primitives: Vec::new(),
        };
    }
    let mut min_x = f32::INFINITY;
    let mut min_y = f32::INFINITY;
    let mut max_x = f32::NEG_INFINITY;
    let mut max_y = f32::NEG_INFINITY;
    let mut include = |x0: f32, y0: f32, x1: f32, y1: f32| {
        min_x = min_x.min(x0);
        min_y = min_y.min(y0);
        max_x = max_x.max(x1);
        max_y = max_y.max(y1);
    };
    for primitive in &primitives {
        primitive_bounds(primitive, measure, &mut include);
    }
    if !min_x.is_finite() || !min_y.is_finite() || !max_x.is_finite() || !max_y.is_finite() {
        return ChartLayout {
            width: 0.0,
            height: 0.0,
            primitives: Vec::new(),
        };
    }
    let shift_x = CHART_PADDING - min_x;
    let shift_y = CHART_PADDING - min_y;
    let width = (max_x - min_x + 2.0 * CHART_PADDING).max(1.0);
    let height = (max_y - min_y + 2.0 * CHART_PADDING).max(1.0);
    let mut output = Vec::with_capacity(primitives.len() + 1);
    output.push(Primitive::Rect {
        x: 0.0,
        y: 0.0,
        width,
        height,
        radius: 0.0,
        fill: Some(BACKGROUND),
        stroke: None,
    });
    for primitive in primitives {
        output.push(translate(primitive, shift_x, shift_y));
    }
    ChartLayout {
        width,
        height,
        primitives: output,
    }
}

fn primitive_bounds(
    primitive: &Primitive,
    measure: &mut dyn FnMut(&str) -> f32,
    include: &mut impl FnMut(f32, f32, f32, f32),
) {
    match primitive {
        Primitive::Rect {
            x,
            y,
            width,
            height,
            stroke,
            ..
        } => {
            let half = stroke.map_or(0.0, |stroke| stroke.width * 0.5);
            include(x - half, y - half, x + width + half, y + height + half);
        }
        Primitive::Circle {
            center,
            radius,
            stroke,
            ..
        } => {
            let half = stroke.map_or(0.0, |stroke| stroke.width * 0.5);
            let radius = radius + half;
            include(
                center.x - radius,
                center.y - radius,
                center.x + radius,
                center.y + radius,
            );
        }
        Primitive::Polyline { points, stroke } => {
            let half = stroke.width * 0.5;
            for point in points {
                include(
                    point.x - half,
                    point.y - half,
                    point.x + half,
                    point.y + half,
                );
            }
        }
        Primitive::Polygon { points, .. } => {
            for point in points {
                include(point.x, point.y, point.x, point.y);
            }
        }
        Primitive::Sector {
            center,
            radius,
            stroke,
            ..
        } => {
            let half = stroke.map_or(0.0, |stroke| stroke.width * 0.5);
            let radius = radius + half;
            include(
                center.x - radius,
                center.y - radius,
                center.x + radius,
                center.y + radius,
            );
        }
        Primitive::Text {
            x,
            y,
            text,
            size,
            align,
            ..
        } => {
            let width = measure_width(measure, text, *size);
            let (left, right) = match align {
                TextAlign::Left => (*x, *x + width),
                TextAlign::Center => (*x - width * 0.5, *x + width * 0.5),
                TextAlign::Right => (*x - width, *x),
            };
            include(left, y - size * 0.6, right, y + size * 0.6);
        }
    }
}

fn translate(primitive: Primitive, x: f32, y: f32) -> Primitive {
    let point = |point: Point| Point {
        x: point.x + x,
        y: point.y + y,
    };
    match primitive {
        Primitive::Rect {
            x: left,
            y: top,
            width,
            height,
            radius,
            fill,
            stroke,
        } => Primitive::Rect {
            x: left + x,
            y: top + y,
            width,
            height,
            radius,
            fill,
            stroke,
        },
        Primitive::Circle {
            center,
            radius,
            fill,
            stroke,
        } => Primitive::Circle {
            center: point(center),
            radius,
            fill,
            stroke,
        },
        Primitive::Polyline { points, stroke } => Primitive::Polyline {
            points: points.into_iter().map(point).collect(),
            stroke,
        },
        Primitive::Polygon { points, fill } => Primitive::Polygon {
            points: points.into_iter().map(point).collect(),
            fill,
        },
        Primitive::Sector {
            center,
            radius,
            start_angle,
            end_angle,
            fill,
            stroke,
        } => Primitive::Sector {
            center: point(center),
            radius,
            start_angle,
            end_angle,
            fill,
            stroke,
        },
        Primitive::Text {
            x: left,
            y: top,
            text,
            size,
            color,
            align,
        } => Primitive::Text {
            x: left + x,
            y: top + y,
            text,
            size,
            color,
            align,
        },
    }
}

fn text_primitive(
    x: f32,
    y: f32,
    text: impl Into<String>,
    size: f32,
    color: Rgb,
    align: TextAlign,
) -> Primitive {
    Primitive::Text {
        x,
        y,
        text: text.into(),
        size,
        color,
        align,
    }
}

const FLOW_NODE_FONT: f32 = 13.0;
const FLOW_EDGE_FONT: f32 = 11.0;
const FLOW_NODE_HEIGHT: f32 = 36.0;
const FLOW_NODE_MIN_WIDTH: f32 = 52.0;
const FLOW_NODE_PAD_X: f32 = 12.0;
const FLOW_COLUMN_GAP_MIN: f32 = 72.0;
const FLOW_ROW_GAP: f32 = 28.0;
const FLOW_LANE_STEP: f32 = 10.0;
const FLOW_PORT_STEP: f32 = 8.0;
const FLOW_ARROW_LENGTH: f32 = 8.0;
const FLOW_ARROW_HALF: f32 = 4.0;
const FLOW_LABEL_GAP: f32 = 8.0;

fn layout_flow(flow: &Flow, measure: &mut dyn FnMut(&str) -> f32) -> Vec<Primitive> {
    let node_count = flow.nodes.len();
    let edge_count = flow.edges.len();
    if node_count == 0 || edge_count == 0 {
        return Vec::new();
    }

    // DFS marks non-self edges to nodes on the current stack as back edges.
    let mut adjacency: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    for (index, edge) in flow.edges.iter().enumerate() {
        if edge.from != edge.to {
            adjacency[edge.from].push(index);
        }
    }
    let mut state = vec![0u8; node_count];
    let mut back = vec![false; edge_count];
    fn visit(
        node: usize,
        edges: &[FlowEdge],
        adjacency: &[Vec<usize>],
        state: &mut [u8],
        back: &mut [bool],
    ) {
        state[node] = 1;
        for &edge in &adjacency[node] {
            let target = edges[edge].to;
            if state[target] == 1 {
                back[edge] = true;
            } else if state[target] == 0 {
                visit(target, edges, adjacency, state, back);
            }
        }
        state[node] = 2;
    }
    for node in 0..node_count {
        if state[node] == 0 {
            visit(node, &flow.edges, &adjacency, &mut state, &mut back);
        }
    }

    // Longest preceding path in the remaining DAG.
    let mut incoming_count = vec![0usize; node_count];
    let mut outgoing: Vec<Vec<usize>> = vec![Vec::new(); node_count];
    for (index, edge) in flow.edges.iter().enumerate() {
        if edge.from != edge.to && !back[index] {
            incoming_count[edge.to] += 1;
            outgoing[edge.from].push(edge.to);
        }
    }
    let mut rank = vec![0usize; node_count];
    let mut queue: VecDeque<usize> = (0..node_count)
        .filter(|&node| incoming_count[node] == 0)
        .collect();
    while let Some(node) = queue.pop_front() {
        for &target in &outgoing[node] {
            rank[target] = rank[target].max(rank[node] + 1);
            incoming_count[target] -= 1;
            if incoming_count[target] == 0 {
                queue.push_back(target);
            }
        }
    }

    let column_count = rank.iter().max().copied().unwrap_or(0) + 1;
    let mut columns: Vec<Vec<usize>> = vec![Vec::new(); column_count];
    for node in 0..node_count {
        columns[rank[node]].push(node);
    }

    let node_widths: Vec<f32> = flow
        .nodes
        .iter()
        .map(|name| {
            (measure_width(measure, name, FLOW_NODE_FONT) + 2.0 * FLOW_NODE_PAD_X)
                .max(FLOW_NODE_MIN_WIDTH)
        })
        .collect();
    let column_widths: Vec<f32> = columns
        .iter()
        .map(|column| {
            column
                .iter()
                .map(|&node| node_widths[node])
                .fold(0.0_f32, f32::max)
        })
        .collect();

    let adjacent: Vec<bool> = flow
        .edges
        .iter()
        .enumerate()
        .map(|(index, edge)| {
            edge.from != edge.to && !back[index] && rank[edge.to] == rank[edge.from] + 1
        })
        .collect();
    let mut corridor_count = vec![0usize; column_count.saturating_sub(1)];
    let mut corridor_lane = vec![0usize; edge_count];
    for index in 0..edge_count {
        if adjacent[index] {
            let corridor = rank[flow.edges[index].from];
            corridor_lane[index] = corridor_count[corridor];
            corridor_count[corridor] += 1;
        }
    }
    let max_corridor = corridor_count.iter().copied().max().unwrap_or(0);
    let max_adjacent_label = flow
        .edges
        .iter()
        .enumerate()
        .filter(|(index, _)| adjacent[*index])
        .filter_map(|(_, edge)| edge.label.as_deref())
        .map(|label| measure_width(measure, label, FLOW_EDGE_FONT))
        .fold(0.0_f32, f32::max);
    let column_gap = FLOW_COLUMN_GAP_MIN.max(
        (max_corridor.saturating_sub(1) as f32) * FLOW_LANE_STEP + 16.0 + 2.0 * max_adjacent_label,
    );

    let mut column_x = vec![0.0_f32; column_count];
    let mut cursor = 0.0_f32;
    for column in 0..column_count {
        column_x[column] = cursor;
        cursor += column_widths[column] + column_gap;
    }
    let stack_height = |count: usize| {
        count as f32 * FLOW_NODE_HEIGHT + count.saturating_sub(1) as f32 * FLOW_ROW_GAP
    };
    let max_stack = columns
        .iter()
        .map(|column| stack_height(column.len()))
        .fold(0.0, f32::max);
    let mut node_x = vec![0.0_f32; node_count];
    let mut node_y = vec![0.0_f32; node_count];
    for (column_index, column) in columns.iter().enumerate() {
        let start = (max_stack - stack_height(column.len())) * 0.5;
        for (row, &node) in column.iter().enumerate() {
            node_x[node] =
                column_x[column_index] + (column_widths[column_index] - node_widths[node]) * 0.5;
            node_y[node] = start + row as f32 * (FLOW_NODE_HEIGHT + FLOW_ROW_GAP);
        }
    }
    let center_x = |node: usize| node_x[node] + node_widths[node] * 0.5;
    let center_y = |node: usize| node_y[node] + FLOW_NODE_HEIGHT * 0.5;

    // Top lanes for skip edges, back edges and self loops.
    let mut top_lane = vec![0usize; edge_count];
    let mut top_count = 0usize;
    let mut has_top_label = false;
    for index in 0..edge_count {
        if !adjacent[index] {
            top_lane[index] = top_count;
            top_count += 1;
            if flow.edges[index].label.is_some() {
                has_top_label = true;
            }
        }
    }
    let top_lane_step = if has_top_label { 18.0 } else { 12.0 };
    let top_lane_y = |edge: usize| -(top_lane[edge] as f32 + 1.0) * top_lane_step;

    // Ports on node tops for all top-routed edges, including both ends of a
    // self loop so the loop has distinct entry and exit points.
    let mut top_start_x = vec![0.0_f32; edge_count];
    let mut top_end_x = vec![0.0_f32; edge_count];
    for node in 0..node_count {
        let mut events: Vec<(usize, bool)> = Vec::new();
        for index in 0..edge_count {
            if adjacent[index] {
                continue;
            }
            if flow.edges[index].from == node {
                events.push((index, true));
            }
            if flow.edges[index].to == node {
                events.push((index, false));
            }
        }
        let spacing = if events.len() > 1 {
            FLOW_PORT_STEP.min(((node_widths[node] - 16.0).max(8.0)) / (events.len() - 1) as f32)
        } else {
            0.0
        };
        for (position, (edge, start)) in events.iter().enumerate() {
            let offset = (position as f32 - (events.len() - 1) as f32 * 0.5) * spacing;
            let x = center_x(node) + offset;
            if *start {
                top_start_x[*edge] = x;
            } else {
                top_end_x[*edge] = x;
            }
        }
    }

    // Side ports for edges between adjacent columns.
    let mut start_port_y = vec![0.0_f32; edge_count];
    let mut end_port_y = vec![0.0_f32; edge_count];
    for node in 0..node_count {
        let starts: Vec<usize> = (0..edge_count)
            .filter(|&index| adjacent[index] && flow.edges[index].from == node)
            .collect();
        let ends: Vec<usize> = (0..edge_count)
            .filter(|&index| adjacent[index] && flow.edges[index].to == node)
            .collect();
        for (edges, target) in [(&starts, &mut start_port_y), (&ends, &mut end_port_y)] {
            let spacing = if edges.len() > 1 {
                FLOW_PORT_STEP.min(((FLOW_NODE_HEIGHT - 16.0).max(8.0)) / (edges.len() - 1) as f32)
            } else {
                0.0
            };
            for (position, &edge) in edges.iter().enumerate() {
                let offset = (position as f32 - (edges.len() - 1) as f32 * 0.5) * spacing;
                target[edge] = center_y(node) + offset;
            }
        }
    }

    let mut primitives = Vec::new();
    for node in 0..node_count {
        primitives.push(Primitive::Rect {
            x: node_x[node],
            y: node_y[node],
            width: node_widths[node],
            height: FLOW_NODE_HEIGHT,
            radius: 6.0,
            fill: Some(BACKGROUND),
            stroke: Some(Stroke {
                color: OUTLINE,
                width: 1.0,
            }),
        });
        primitives.push(text_primitive(
            center_x(node),
            center_y(node),
            &flow.nodes[node],
            FLOW_NODE_FONT,
            TEXT,
            TextAlign::Center,
        ));
    }

    let arrow_direction = |x: f32, y: f32| Point { x, y };
    for (index, edge) in flow.edges.iter().enumerate() {
        if adjacent[index] {
            let corridor = rank[edge.from];
            let lane = corridor_lane[index];
            let lanes = corridor_count[corridor];
            let gap_left = column_x[corridor] + column_widths[corridor];
            let corridor_center = gap_left + column_gap * 0.5;
            let lane_x =
                corridor_center + (lane as f32 - (lanes as f32 - 1.0) * 0.5) * FLOW_LANE_STEP;
            let start = Point {
                x: node_x[edge.from] + node_widths[edge.from],
                y: start_port_y[index],
            };
            let end = Point {
                x: node_x[edge.to],
                y: end_port_y[index],
            };
            let base = Point {
                x: end.x - FLOW_ARROW_LENGTH,
                y: end.y,
            };
            primitives.push(Primitive::Polyline {
                points: vec![
                    start,
                    Point {
                        x: lane_x,
                        y: start.y,
                    },
                    Point {
                        x: lane_x,
                        y: end.y,
                    },
                    base,
                ],
                stroke: Stroke {
                    color: AXIS,
                    width: 1.5,
                },
            });
            primitives.push(Primitive::Polygon {
                points: arrow_points(end, arrow_direction(1.0, 0.0)),
                fill: AXIS,
            });
            if let Some(label) = &edge.label {
                primitives.push(text_primitive(
                    lane_x + FLOW_LABEL_GAP,
                    (start.y + end.y) * 0.5,
                    label,
                    FLOW_EDGE_FONT,
                    TEXT,
                    TextAlign::Left,
                ));
            }
        } else {
            let lane_y = top_lane_y(index);
            let start = Point {
                x: top_start_x[index],
                y: node_y[edge.from],
            };
            let end_x = top_end_x[index];
            let end = Point {
                x: end_x,
                y: node_y[edge.to],
            };
            let base = Point {
                x: end.x,
                y: end.y - FLOW_ARROW_LENGTH,
            };
            primitives.push(Primitive::Polyline {
                points: vec![
                    start,
                    Point {
                        x: start.x,
                        y: lane_y,
                    },
                    Point {
                        x: end_x,
                        y: lane_y,
                    },
                    base,
                ],
                stroke: Stroke {
                    color: AXIS,
                    width: 1.5,
                },
            });
            primitives.push(Primitive::Polygon {
                points: arrow_points(end, arrow_direction(0.0, 1.0)),
                fill: AXIS,
            });
            if let Some(label) = &edge.label {
                primitives.push(text_primitive(
                    (start.x + end_x) * 0.5,
                    lane_y + 10.5,
                    label,
                    FLOW_EDGE_FONT,
                    TEXT,
                    TextAlign::Center,
                ));
            }
        }
    }
    primitives
}

fn arrow_points(tip: Point, direction: Point) -> Vec<Point> {
    let base = Point {
        x: tip.x - direction.x * FLOW_ARROW_LENGTH,
        y: tip.y - direction.y * FLOW_ARROW_LENGTH,
    };
    let perpendicular = Point {
        x: -direction.y,
        y: direction.x,
    };
    vec![
        tip,
        Point {
            x: base.x + perpendicular.x * FLOW_ARROW_HALF,
            y: base.y + perpendicular.y * FLOW_ARROW_HALF,
        },
        Point {
            x: base.x - perpendicular.x * FLOW_ARROW_HALF,
            y: base.y - perpendicular.y * FLOW_ARROW_HALF,
        },
    ]
}

fn layout_pie(pie: &Pie, _measure: &mut dyn FnMut(&str) -> f32) -> Vec<Primitive> {
    const RADIUS: f32 = 96.0;
    const LEGEND_FONT: f32 = 12.0;
    const LEGEND_ROW: f32 = 19.0;
    const SWATCH: f32 = 10.0;
    const SWATCH_GAP: f32 = 8.0;
    const PIE_LEGEND_GAP: f32 = 28.0;

    let max_value = pie
        .slices
        .iter()
        .map(|slice| slice.value)
        .fold(0.0_f64, f64::max);
    if max_value <= 0.0 {
        return Vec::new();
    }
    let scaled: Vec<f64> = pie
        .slices
        .iter()
        .map(|slice| slice.value / max_value)
        .collect();
    let total: f64 = scaled.iter().sum();
    if !total.is_finite() || total <= 0.0 {
        return Vec::new();
    }
    let positive = pie.slices.iter().filter(|slice| slice.value > 0.0).count();
    let legend_height = pie.slices.len() as f32 * LEGEND_ROW;
    let content_height = (RADIUS * 2.0).max(legend_height);
    let center = Point {
        x: RADIUS,
        y: content_height * 0.5,
    };
    let mut primitives = Vec::new();
    let mut angle: f32 = -FRAC_PI_2 as f32;
    for (index, slice) in pie.slices.iter().enumerate() {
        let color = palette(index);
        if slice.value > 0.0 {
            if positive == 1 {
                primitives.push(Primitive::Circle {
                    center,
                    radius: RADIUS,
                    fill: Some(color),
                    stroke: None,
                });
            } else {
                let span = ((scaled[index] / total) * TAU as f64) as f32;
                let start = angle;
                let end = angle + span;
                // A positive slice can still lose its angle when its share is
                // below f32 precision. Skip that sector but keep its legend row.
                if end != start {
                    primitives.push(Primitive::Sector {
                        center,
                        radius: RADIUS,
                        start_angle: start,
                        end_angle: end,
                        fill: color,
                        stroke: Some(Stroke {
                            color: BACKGROUND,
                            width: 1.5,
                        }),
                    });
                    angle = end;
                }
            }
        }
    }
    let legend_x = RADIUS * 2.0 + PIE_LEGEND_GAP;
    let legend_top = (content_height - legend_height) * 0.5;
    for (index, slice) in pie.slices.iter().enumerate() {
        let row_center = legend_top + index as f32 * LEGEND_ROW + LEGEND_ROW * 0.5;
        let color = palette(index);
        primitives.push(Primitive::Rect {
            x: legend_x,
            y: row_center - SWATCH * 0.5,
            width: SWATCH,
            height: SWATCH,
            radius: 2.0,
            fill: Some(color),
            stroke: None,
        });
        let percent = percentage(
            if slice.value > 0.0 {
                scaled[index] / total
            } else {
                0.0
            },
            slice.value > 0.0,
        );
        primitives.push(text_primitive(
            legend_x + SWATCH + SWATCH_GAP,
            row_center,
            format!("{} {} ({percent})", slice.name, slice.value_text),
            LEGEND_FONT,
            TEXT,
            TextAlign::Left,
        ));
    }
    primitives
}

fn percentage(ratio: f64, positive: bool) -> String {
    if !positive {
        return "0%".to_owned();
    }
    // `ratio` is a normalized share. A tiny positive input may underflow to
    // zero during normalization, but it still has a positive (unrounded) share.
    if ratio <= 0.0 || ratio * 100.0 < 0.01 {
        return "<0.01%".to_owned();
    }
    let percent = ratio * 100.0;
    let rounded = format!("{percent:.2}");
    format!("{}%", rounded.trim_end_matches('0').trim_end_matches('.'))
}

fn layout_xy(xy: &Xy, measure: &mut dyn FnMut(&str) -> f32) -> Vec<Primitive> {
    const TICK_FONT: f32 = 11.0;
    const LABEL_FONT: f32 = 12.0;
    const LEGEND_FONT: f32 = 12.0;
    const LEGEND_ROW: f32 = 20.0;
    const LEGEND_SWATCH: f32 = 18.0;
    const LEGEND_ITEM_GAP: f32 = 16.0;
    const PLOT_HEIGHT: f32 = 260.0;
    const BAR_WIDTH: f32 = 16.0;
    const BAR_GAP: f32 = 4.0;
    const MARKER_RADIUS: f32 = 3.0;
    const LINE_WIDTH: f32 = 2.0;
    const PLOT_TOP_GAP: f32 = 12.0;
    const TICK_GAP: f32 = 10.0;
    const CATEGORY_ROW: f32 = 20.0;
    const AXIS_LABEL_ROW: f32 = 18.0;
    const TICK_COUNT: usize = 5;

    let category_count = xy.categories.len();
    let series_count = xy.series.len();
    if category_count == 0 || series_count == 0 {
        return Vec::new();
    }

    // Divide every value by one common scale before doing any arithmetic so
    // large finite inputs neither overflow nor lose the relative geometry.
    let max_abs = xy
        .series
        .iter()
        .flat_map(|series| series.values.iter())
        .fold(0.0_f64, |maximum, value| maximum.max(value.abs()));
    let scale = max_abs.max(1.0);
    let normalized: Vec<Vec<f64>> = xy
        .series
        .iter()
        .map(|series| series.values.iter().map(|value| value / scale).collect())
        .collect();
    let mut data_min = 0.0_f64;
    let mut data_max = 0.0_f64;
    for value in normalized.iter().flatten() {
        data_min = data_min.min(*value);
        data_max = data_max.max(*value);
    }
    if data_min == 0.0 && data_max == 0.0 {
        data_max = 1.0;
    }
    let range = data_max - data_min;
    if !range.is_finite() || range <= 0.0 {
        return Vec::new();
    }
    let ticks: Vec<f64> = (0..TICK_COUNT)
        .map(|index| data_min + range * index as f64 / (TICK_COUNT - 1) as f64)
        .collect();
    let tick_labels: Vec<String> = ticks
        .iter()
        .map(|tick| format_number(tick * scale))
        .collect();
    let tick_width = tick_labels
        .iter()
        .map(|label| measure_width(measure, label, TICK_FONT))
        .fold(0.0_f32, f32::max);
    let plot_left = tick_width + TICK_GAP + 2.0;

    let bar_count = xy
        .series
        .iter()
        .filter(|series| series.kind == SeriesKind::Bar)
        .count();
    let bar_group = if bar_count > 0 {
        bar_count as f32 * BAR_WIDTH + (bar_count - 1) as f32 * BAR_GAP
    } else {
        0.0
    };
    let max_category = xy
        .categories
        .iter()
        .map(|category| measure_width(measure, category, LABEL_FONT))
        .fold(0.0_f32, f32::max);
    let band = 56.0_f32.max(max_category + 12.0).max(bar_group + 24.0);
    let plot_width = band * category_count as f32;
    let plot_right = plot_left + plot_width;

    // Legend wraps to the plot width (at least 320) and preserves input order.
    let legend_wrap = plot_width.max(320.0);
    let mut legend_primitives = Vec::new();
    let mut legend_row = 0usize;
    let mut legend_x = 0.0_f32;
    for (index, series) in xy.series.iter().enumerate() {
        let text_width = measure_width(measure, &series.name, LEGEND_FONT);
        let item_width = LEGEND_SWATCH + 4.0 + text_width;
        if legend_x > 0.0 && legend_x + item_width > legend_wrap {
            legend_row += 1;
            legend_x = 0.0;
        }
        let row_center = legend_row as f32 * LEGEND_ROW + LEGEND_ROW * 0.5;
        let color = palette(index);
        match series.kind {
            SeriesKind::Bar => legend_primitives.push(Primitive::Rect {
                x: legend_x,
                y: row_center - 5.0,
                width: 12.0,
                height: 10.0,
                radius: 2.0,
                fill: Some(color),
                stroke: None,
            }),
            SeriesKind::Line => {
                legend_primitives.push(Primitive::Polyline {
                    points: vec![
                        Point {
                            x: legend_x,
                            y: row_center,
                        },
                        Point {
                            x: legend_x + 14.0,
                            y: row_center,
                        },
                    ],
                    stroke: Stroke { color, width: 2.0 },
                });
                legend_primitives.push(Primitive::Circle {
                    center: Point {
                        x: legend_x + 7.0,
                        y: row_center,
                    },
                    radius: 2.5,
                    fill: Some(color),
                    stroke: None,
                });
            }
        }
        legend_primitives.push(text_primitive(
            legend_x + LEGEND_SWATCH + 4.0,
            row_center,
            &series.name,
            LEGEND_FONT,
            TEXT,
            TextAlign::Left,
        ));
        legend_x += item_width + LEGEND_ITEM_GAP;
    }
    let legend_height = (legend_row + 1) as f32 * LEGEND_ROW;
    let plot_top = legend_height + PLOT_TOP_GAP;
    let plot_bottom = plot_top + PLOT_HEIGHT;
    let category_y = plot_bottom + CATEGORY_ROW * 0.5;
    let x_label_y = plot_bottom + CATEGORY_ROW + AXIS_LABEL_ROW * 0.5;
    let map_y = |value: f64| -> f32 {
        let ratio = (value - data_min) / range;
        plot_top + (1.0 - ratio) as f32 * PLOT_HEIGHT
    };
    let zero_y = map_y(0.0);
    let category_center = |index: usize| -> f32 { plot_left + (index as f32 + 0.5) * band };

    let mut primitives = Vec::new();
    for (tick, label) in ticks.iter().zip(&tick_labels) {
        let y = map_y(*tick);
        if (y - zero_y).abs() > 0.01 {
            primitives.push(Primitive::Polyline {
                points: vec![Point { x: plot_left, y }, Point { x: plot_right, y }],
                stroke: Stroke {
                    color: OUTLINE,
                    width: 0.5,
                },
            });
        }
        primitives.push(text_primitive(
            plot_left - TICK_GAP,
            y,
            label,
            TICK_FONT,
            TEXT,
            TextAlign::Right,
        ));
    }
    primitives.push(Primitive::Polyline {
        points: vec![
            Point {
                x: plot_left,
                y: plot_top,
            },
            Point {
                x: plot_left,
                y: plot_bottom,
            },
        ],
        stroke: Stroke {
            color: AXIS,
            width: 1.0,
        },
    });
    primitives.push(Primitive::Polyline {
        points: vec![
            Point {
                x: plot_left,
                y: plot_bottom,
            },
            Point {
                x: plot_right,
                y: plot_bottom,
            },
        ],
        stroke: Stroke {
            color: AXIS,
            width: 1.0,
        },
    });
    primitives.push(Primitive::Polyline {
        points: vec![
            Point {
                x: plot_left,
                y: zero_y,
            },
            Point {
                x: plot_right,
                y: zero_y,
            },
        ],
        stroke: Stroke {
            color: AXIS,
            width: 1.0,
        },
    });

    let mut bar_position = 0usize;
    for (series_index, series) in xy.series.iter().enumerate() {
        if series.kind != SeriesKind::Bar {
            continue;
        }
        for category_index in 0..category_count {
            let y = map_y(normalized[series_index][category_index]);
            let height = (y - zero_y).abs();
            if height <= 0.0 {
                continue;
            }
            let x = category_center(category_index) - bar_group * 0.5
                + bar_position as f32 * (BAR_WIDTH + BAR_GAP);
            primitives.push(Primitive::Rect {
                x,
                y: y.min(zero_y),
                width: BAR_WIDTH,
                height,
                radius: 0.0,
                fill: Some(palette(series_index)),
                stroke: None,
            });
        }
        bar_position += 1;
    }
    for (series_index, series) in xy.series.iter().enumerate() {
        if series.kind != SeriesKind::Line {
            continue;
        }
        let color = palette(series_index);
        let points: Vec<Point> = (0..category_count)
            .map(|category_index| Point {
                x: category_center(category_index),
                y: map_y(normalized[series_index][category_index]),
            })
            .collect();
        if points.len() >= 2 {
            primitives.push(Primitive::Polyline {
                points: points.clone(),
                stroke: Stroke {
                    color,
                    width: LINE_WIDTH,
                },
            });
        }
        for point in points {
            primitives.push(Primitive::Circle {
                center: point,
                radius: MARKER_RADIUS,
                fill: Some(color),
                stroke: None,
            });
        }
    }
    for (index, category) in xy.categories.iter().enumerate() {
        primitives.push(text_primitive(
            category_center(index),
            category_y,
            category,
            LABEL_FONT,
            TEXT,
            TextAlign::Center,
        ));
    }
    primitives.push(text_primitive(
        plot_left + plot_width * 0.5,
        x_label_y,
        &xy.x_label,
        LABEL_FONT,
        TEXT,
        TextAlign::Center,
    ));
    primitives.extend(legend_primitives);
    primitives
}

fn format_number(value: f64) -> String {
    if value == 0.0 {
        return "0".to_owned();
    }
    let magnitude = value.abs();
    if magnitude >= 1e6 || magnitude < 1e-4 {
        let text = format!("{value:.4e}");
        if let Some((mantissa, exponent)) = text.split_once('e') {
            let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
            format!("{mantissa}e{exponent}")
        } else {
            text
        }
    } else {
        let text = format!("{value:.4}");
        text.trim_end_matches('0').trim_end_matches('.').to_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measure(text: &str) -> f32 {
        text.chars().count() as f32 * MEASURE_EM
    }

    fn parse(style: &str, info: &str, source: &str) -> Result<Chart, ChartError> {
        parse_fence(style, info, source).unwrap()
    }

    fn parse_ok(style: &str, info: &str, source: &str) -> Chart {
        parse(style, info, source).unwrap()
    }

    fn text_primitives(layout: &ChartLayout) -> Vec<&str> {
        layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    fn assert_inside(layout: &ChartLayout) {
        for primitive in &layout.primitives {
            match primitive {
                Primitive::Rect {
                    x,
                    y,
                    width,
                    height,
                    ..
                } => {
                    assert!(*x >= 0.0 && *y >= 0.0, "{primitive:?}");
                    assert!(*x + *width <= layout.width, "{primitive:?}");
                    assert!(*y + *height <= layout.height, "{primitive:?}");
                }
                Primitive::Circle { center, radius, .. } => {
                    assert!(center.x - radius >= 0.0 && center.y - radius >= 0.0);
                    assert!(center.x + radius <= layout.width);
                    assert!(center.y + radius <= layout.height);
                }
                Primitive::Polyline { points, stroke } => {
                    for point in points {
                        assert!(point.x >= 0.0 && point.x <= layout.width, "{primitive:?}");
                        assert!(
                            point.y >= stroke.width * 0.5 && point.y <= layout.height,
                            "{primitive:?}"
                        );
                    }
                }
                Primitive::Polygon { points, .. } => {
                    for point in points {
                        assert!(point.x >= 0.0 && point.x <= layout.width);
                        assert!(point.y >= 0.0 && point.y <= layout.height);
                    }
                }
                Primitive::Sector { center, radius, .. } => {
                    assert!(center.x - radius >= 0.0);
                    assert!(center.y - radius >= 0.0);
                    assert!(center.x + radius <= layout.width);
                    assert!(center.y + radius <= layout.height);
                }
                Primitive::Text {
                    x,
                    y,
                    text,
                    size,
                    align,
                    ..
                } => {
                    let width = measure_width(&mut |text| measure(text), text, *size);
                    let (left, right) = match align {
                        TextAlign::Left => (*x, *x + width),
                        TextAlign::Center => (*x - width * 0.5, *x + width * 0.5),
                        TextAlign::Right => (*x - width, *x),
                    };
                    assert!(
                        left >= 0.0 && right <= layout.width,
                        "{text:?} {left} {right}"
                    );
                    assert!(*y - size * 0.6 >= 0.0 && *y + size * 0.6 <= layout.height);
                }
            }
        }
    }

    #[test]
    fn parses_the_user_examples() {
        let flow = parse(
            "fenced",
            "flow",
            "시작 -> 요청 받기\n요청 받기 --성공--> 완료\n요청 받기 --실패--> 재시도\n",
        );
        let Chart::Flow(flow) = flow.unwrap() else {
            panic!()
        };
        assert_eq!(flow.nodes, ["시작", "요청 받기", "완료", "재시도"]);
        assert_eq!(flow.edges.len(), 3);
        assert_eq!(flow.edges[1].label.as_deref(), Some("성공"));
        assert_eq!(flow.edges[2].label.as_deref(), Some("실패"));

        let pie = parse("fenced", "pie", "S&P500, 60\nCSI300, 20\nNifty50, 20\n");
        let Chart::Pie(pie) = pie.unwrap() else {
            panic!()
        };
        assert_eq!(pie.slices.len(), 3);
        assert_eq!(pie.slices[0].name, "S&P500");
        assert_eq!(pie.slices[0].value, 60.0);

        let xy = parse(
            "fenced",
            "xy",
            "월, l:게시물, 좋아요\n1월, 120, 300\n2월, 150, 420\n",
        );
        let Chart::Xy(xy) = xy.unwrap() else { panic!() };
        assert_eq!(xy.x_label, "월");
        assert_eq!(xy.categories, ["1월", "2월"]);
        assert_eq!(xy.series[0].name, "게시물");
        assert_eq!(xy.series[0].kind, SeriesKind::Line);
        assert_eq!(xy.series[1].name, "좋아요");
        assert_eq!(xy.series[1].kind, SeriesKind::Bar);
        assert_eq!(xy.series[0].values, [120.0, 150.0]);
        assert_eq!(xy.series[1].values, [300.0, 420.0]);
    }

    #[test]
    fn only_exact_lower_case_fence_names_are_charts() {
        let source = "A -> B\n";
        assert!(parse_fence("fenced", "flow", source).is_some());
        assert!(parse_fence("fenced", " flow ", source).is_some());
        assert!(parse_fence("fenced", "Flow", source).is_none());
        assert!(parse_fence("fenced", "flow hint", source).is_none());
        assert!(parse_fence("fenced", "text", source).is_none());
        assert!(parse_fence("fenced", "", source).is_none());
        assert!(parse_fence("indent", "flow", source).is_none());
        let inline = "`flow A -> B`";
        assert!(parse_fence("fenced", "markdown", inline).is_none());
    }

    #[test]
    fn flow_rejects_malformed_and_oversized_inputs() {
        for (source, message) in [
            (
                "A -> B -> C",
                "화살표(->)는 한 줄에 정확히 하나여야 합니다.",
            ),
            ("A --> B", "화살표 설명은 `--설명-->` 형식으로 적어 주세요."),
            ("A ----> B", "연결 설명이 비어 있습니다."),
            ("A --   --> B", "연결 설명이 비어 있습니다."),
            ("-> B", "출발 노드를 적어 주세요."),
            ("A ->", "도착 노드를 적어 주세요."),
        ] {
            let error = parse("fenced", "flow", source).unwrap_err();
            assert_eq!(error.message, message, "{source}");
            assert_eq!(error.line, Some(1));
        }
        let repeated = "A -> B\nA -> B\n";
        let Chart::Flow(flow) = parse_ok("fenced", "flow", repeated) else {
            panic!()
        };
        assert_eq!(flow.nodes, ["A", "B"]);
        assert_eq!(flow.edges.len(), 2);
        let spaced = "  A   ->   B  \nA--x-->B\n";
        let Chart::Flow(flow) = parse_ok("fenced", "flow", spaced) else {
            panic!()
        };
        assert_eq!(flow.nodes, ["A", "B"]);
        assert_eq!(flow.edges[1].label.as_deref(), Some("x"));
        let long = format!("{} -> B", "가".repeat(121));
        assert!(parse("fenced", "flow", &long).is_err());
        let nodes: String = (0..33)
            .map(|index| format!("N{index} -> N{}\n", index + 1))
            .collect();
        let error = parse("fenced", "flow", &nodes).unwrap_err();
        assert_eq!(error.line, Some(32));
        let edges: String = (0..49).map(|_| "A -> B\n").collect();
        let error = parse("fenced", "flow", &edges).unwrap_err();
        assert_eq!(error.line, Some(49));
        assert!(parse("fenced", "flow", "\n \n").is_err());
    }

    #[test]
    fn pie_rejects_invalid_values_and_keeps_tokens() {
        for source in [
            "A, -1", "A, NaN", "A, inf", "A, nope", "A", "A, 1, 2", ", 1", "A, ",
        ] {
            let error = parse("fenced", "pie", source).unwrap_err();
            assert_eq!(error.line, Some(1), "{source}");
        }
        assert!(parse("fenced", "pie", "A, 0\nB, 0\n").is_err());
        assert!(parse("fenced", "pie", "").is_err());
        let Chart::Pie(pie) = parse_ok("fenced", "pie", "A, 60.0\n\nB, 0\nA, 1e2\n") else {
            panic!()
        };
        assert_eq!(pie.slices.len(), 3);
        assert_eq!(pie.slices[0].value_text, "60.0");
        assert_eq!(pie.slices[1].value_text, "0");
        assert_eq!(pie.slices[2].value_text, "1e2");
        assert_eq!(pie.slices[2].value, 100.0);
        let items: String = (0..25).map(|index| format!("I{index}, 1\n")).collect();
        let error = parse("fenced", "pie", &items).unwrap_err();
        assert_eq!(error.line, Some(25));
    }

    #[test]
    fn xy_rejects_invalid_tables_and_counts_real_lines() {
        for source in ["month", "month, ", ", a", "month, l:", "month\n1, 2"] {
            assert!(parse("fenced", "xy", source).is_err(), "{source}");
        }
        let error = parse("fenced", "xy", "x, a, b\n1, 2\n").unwrap_err();
        assert_eq!(error.line, Some(2));
        assert_eq!(error.message, "각 행의 열 수가 헤더와 일치하지 않습니다.");
        for source in ["x, a\n1, nan\n", "x, a\n1, inf\n", "x, a\n1, nope\n"] {
            let error = parse("fenced", "xy", source).unwrap_err();
            assert_eq!(error.line, Some(2));
        }
        let error = parse("fenced", "xy", "x, a\n, 1\n").unwrap_err();
        assert_eq!(error.line, Some(2));

        let mut source = String::from("x, a\n\n");
        for row in 1..=65 {
            source.push_str(&format!("{row}, {row}\n"));
            if row < 65 {
                source.push('\n');
            }
        }
        let error = parse("fenced", "xy", &source).unwrap_err();
        assert_eq!(error.line, Some(131));
        assert_eq!(
            error.message,
            "XY 데이터 행은 최대 64개까지 표시할 수 있습니다."
        );

        let mut valid = String::from("x, a\n\n");
        for row in 1..=64 {
            valid.push_str(&format!("{row}, {row}\n\n"));
        }
        let Chart::Xy(xy) = parse_ok("fenced", "xy", &valid) else {
            panic!()
        };
        assert_eq!(xy.categories.len(), 64);

        let thirteen: String = format!(
            "x, {}\n1, {}\n",
            (0..13)
                .map(|i| format!("s{i}"))
                .collect::<Vec<_>>()
                .join(", "),
            (0..13).map(|_| "1").collect::<Vec<_>>().join(", ")
        );
        let error = parse("fenced", "xy", &thirteen).unwrap_err();
        assert_eq!(error.message, "XY 계열은 최대 12개까지 표시할 수 있습니다.");

        let Chart::Xy(xy) = parse_ok(
            "fenced",
            "xy",
            "x, l:line, L:not-line, l:two\n1, -1.5, 2e2, .5\n1, 3, 4, 5\n",
        ) else {
            panic!()
        };
        assert_eq!(
            xy.categories,
            ["1", "1"],
            "numeric-looking and duplicate X labels stay separate categories"
        );
        assert_eq!(xy.series[0].kind, SeriesKind::Line);
        assert_eq!(xy.series[1].name, "L:not-line");
        assert_eq!(xy.series[1].kind, SeriesKind::Bar);
        assert_eq!(xy.series[2].kind, SeriesKind::Line);
        assert_eq!(xy.series[0].values, [-1.5, 3.0]);
    }

    #[test]
    fn source_size_and_crlf_are_handled() {
        let source = format!("A -> B\n{}", "x".repeat(16 * 1024));
        let error = parse("fenced", "flow", &source).unwrap_err();
        assert_eq!(error.line, None);
        let Chart::Pie(pie) = parse_ok("fenced", "pie", "A, 1\r\n\r\nB, 2\r\n") else {
            panic!()
        };
        assert_eq!(pie.slices.len(), 2);
        assert_eq!(
            parse("fenced", "pie", "\nA, 1\nB, bad\n").unwrap_err().line,
            Some(3)
        );
    }

    #[test]
    fn flow_layout_handles_branches_cycles_loops_and_parallel_edges() {
        let source = "시작 -> 요청 받기\n요청 받기 --성공--> 완료\n요청 받기 --실패--> 재시도\n재시도 -> 요청 받기\n재시도 -> 재시도\n완료 -> 종료\n재시도 --성공--> 종료\n시작 -> 종료\n";
        let Chart::Flow(flow) = parse_ok("fenced", "flow", source) else {
            panic!()
        };
        let layout = layout_chart(&Chart::Flow(flow), measure);
        assert!(layout.width > 200.0 && layout.height > 100.0);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        for label in [
            "시작",
            "요청 받기",
            "완료",
            "재시도",
            "종료",
            "성공",
            "실패",
        ] {
            assert!(texts.contains(&label), "{label} missing: {texts:?}");
        }
        assert_eq!(
            layout
                .primitives
                .iter()
                .filter(|primitive| matches!(primitive, Primitive::Polygon { .. }))
                .count(),
            8
        );
        let nodes: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Rect {
                    stroke: Some(_), ..
                } => Some(primitive),
                _ => None,
            })
            .collect();
        assert_eq!(nodes.len(), 5);
        // The backward edge, the loop and the skip edge all take the top
        // lanes, so their shafts must start above every node.
        let top_edges = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Polyline { points, .. } if points.len() == 4 => Some(points),
                _ => None,
            })
            .filter(|points| (points[0].y - points[1].y).abs() > 1.0)
            .count();
        assert_eq!(top_edges, 3);
    }

    #[test]
    fn flow_layout_of_the_user_example_keeps_labels_inside() {
        let Chart::Flow(flow) = parse_ok(
            "fenced",
            "flow",
            "시작 -> 요청 받기\n요청 받기 --성공--> 완료\n요청 받기 --실패--> 재시도\n",
        ) else {
            panic!()
        };
        let layout = layout_chart(&Chart::Flow(flow), measure);
        assert_inside(&layout);
        let text = |label: &str| {
            layout
                .primitives
                .iter()
                .find_map(|primitive| match primitive {
                    Primitive::Text { text, x, y, .. } if text == label => Some((*x, *y)),
                    _ => None,
                })
                .unwrap()
        };
        let start = text("시작");
        let request = text("요청 받기");
        let complete = text("완료");
        let retry = text("재시도");
        assert!(start.0 < request.0 && request.0 < complete.0);
        assert!((complete.0 - retry.0).abs() < 0.01);
        assert_ne!(complete.1, retry.1);
        assert!(text("성공").0 > request.0);
        assert!(text("실패").0 > request.0);
    }

    #[test]
    fn pie_layout_distinguishes_single_majority_zero_and_tiny_slices() {
        let single = parse("fenced", "pie", "Only, 5\n").unwrap();
        let layout = layout_chart(&single, measure);
        assert_inside(&layout);
        let circles = layout
            .primitives
            .iter()
            .filter(|primitive| matches!(primitive, Primitive::Circle { .. }))
            .count();
        assert_eq!(circles, 1);
        assert!(
            !layout
                .primitives
                .iter()
                .any(|primitive| matches!(primitive, Primitive::Sector { .. }))
        );
        assert!(text_primitives(&layout).contains(&"Only 5 (100%)"));

        let majority = parse("fenced", "pie", "Big, 80\nSmall, 20\n").unwrap();
        let layout = layout_chart(&majority, measure);
        assert_inside(&layout);
        let sectors: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Sector {
                    start_angle,
                    end_angle,
                    ..
                } => Some((*start_angle, *end_angle)),
                _ => None,
            })
            .collect();
        assert_eq!(sectors.len(), 2);
        assert!((sectors[0].0 + FRAC_PI_2 as f32).abs() < 1e-5);
        assert!((sectors[0].1 - sectors[1].0).abs() < 1e-5);
        assert!((sectors[1].1 - (sectors[0].0 + TAU as f32)).abs() < 1e-3);
        assert!((sectors[0].1 - sectors[0].0) > std::f64::consts::PI as f32);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"Big 80 (80%)"));
        assert!(texts.contains(&"Small 20 (20%)"));

        let zero = parse("fenced", "pie", "A, 50\nZero, 0\nB, 50\n").unwrap();
        let layout = layout_chart(&zero, measure);
        assert_inside(&layout);
        assert_eq!(
            layout
                .primitives
                .iter()
                .filter(|primitive| matches!(primitive, Primitive::Sector { .. }))
                .count(),
            2
        );
        assert!(text_primitives(&layout).contains(&"Zero 0 (0%)"));

        let tiny = parse("fenced", "pie", "All, 1000000\nSpeck, 1\n").unwrap();
        let layout = layout_chart(&tiny, measure);
        assert!(text_primitives(&layout).contains(&"Speck 1 (<0.01%)"));

        let huge = parse("fenced", "pie", "A, 1.7e308\nB, 1.7e307\nC, 0\n").unwrap();
        let layout = layout_chart(&huge, measure);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"A 1.7e308 (90.91%)"), "{texts:?}");
        assert!(texts.contains(&"B 1.7e307 (9.09%)"), "{texts:?}");
    }

    #[test]
    fn pie_handles_underflowed_and_nearly_full_slices() {
        let chart = parse("fenced", "pie", "A, 1e300\nB, 1e-300\n").unwrap();
        let layout = layout_chart(&chart, measure);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"A 1e300 (100%)"), "{texts:?}");
        assert!(texts.contains(&"B 1e-300 (<0.01%)"), "{texts:?}");
        // B is positive but its normalized share underflowed to zero. Its
        // sector is omitted while its legend row stays visible.
        let sectors: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Sector {
                    start_angle,
                    end_angle,
                    ..
                } => Some((*start_angle, *end_angle)),
                _ => None,
            })
            .collect();
        assert_eq!(sectors.len(), 1, "{sectors:?}");
        assert!(sectors[0].1 > sectors[0].0);
        assert!((sectors[0].1 - sectors[0].0) > std::f64::consts::PI as f32);

        let chart = parse("fenced", "pie", "A, 1\nB, 1e-12\n").unwrap();
        let layout = layout_chart(&chart, measure);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"A 1 (100%)"), "{texts:?}");
        assert!(texts.contains(&"B 1e-12 (<0.01%)"), "{texts:?}");
        // B's slice angle is below f32 precision at this position, so only
        // A's nearly-full sector is drawn.
        assert_eq!(
            layout
                .primitives
                .iter()
                .filter(|primitive| matches!(primitive, Primitive::Sector { .. }))
                .count(),
            1
        );
    }

    #[test]
    fn pie_uses_twelve_colors_and_keeps_zero_legend_entries() {
        let source: String = (0..14).map(|index| format!("I{index}, 1\n")).collect();
        let chart = parse("fenced", "pie", &source).unwrap();
        let layout = layout_chart(&chart, measure);
        assert_inside(&layout);
        let sectors: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Sector { fill, stroke, .. } => Some((*fill, *stroke)),
                _ => None,
            })
            .collect();
        assert_eq!(sectors.len(), 14);
        assert_eq!(sectors[0].0, sectors[12].0);
        assert!(sectors.windows(2).all(|pair| pair[0].0 != pair[1].0));
        assert_eq!(sectors[0].1.map(|stroke| stroke.color), Some(BACKGROUND));
    }

    #[test]
    fn xy_layout_mixes_bars_and_lines_for_the_user_example() {
        let Chart::Xy(xy) = parse_ok(
            "fenced",
            "xy",
            "월, l:게시물, 좋아요\n1월, 120, 300\n2월, 150, 420\n",
        ) else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(xy), measure);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"게시물"));
        assert!(texts.contains(&"좋아요"));
        assert!(!texts.contains(&"l:게시물"));
        assert!(texts.contains(&"월"));
        assert!(texts.contains(&"1월") && texts.contains(&"2월"));
        let bars: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Rect {
                    fill: Some(_),
                    height,
                    ..
                } if *height > 0.0 => Some(primitive),
                _ => None,
            })
            .collect();
        // Background plus two data bars. Legend bar swatch is a 10px-high Rect
        // as well, so count only plot bars by their width.
        let plot_bars: Vec<_> = bars
            .iter()
            .filter(|primitive| {
                matches!(primitive, Primitive::Rect { width, .. } if (*width - 16.0).abs() < 0.01)
            })
            .collect();
        assert_eq!(plot_bars.len(), 2);
        let line_segments = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Polyline { points, stroke }
                    if stroke.width == 2.0 && points.len() == 2 =>
                {
                    Some(points)
                }
                _ => None,
            })
            .collect::<Vec<_>>();
        assert!(!line_segments.is_empty());
        let markers = layout
            .primitives
            .iter()
            .filter(|primitive| {
                matches!(primitive, Primitive::Circle { radius, .. } if (*radius - 3.0).abs() < 0.01)
            })
            .count();
        assert_eq!(markers, 2);
        let bar_rects: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Rect {
                    width,
                    fill: Some(fill),
                    ..
                } if (*width - 16.0).abs() < 0.01 => Some(*fill),
                _ => None,
            })
            .collect();
        assert_eq!(bar_rects[0], palette(1));
    }

    #[test]
    fn xy_layout_handles_grouped_negative_single_point_zero_and_large_values() {
        let Chart::Xy(xy) = parse_ok("fenced", "xy", "x, a, b, c\nA, 10, -5, 4\nB, 20, -10, 8\n")
        else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(xy), measure);
        assert_inside(&layout);
        let bar_rects: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Rect {
                    width,
                    fill: Some(fill),
                    y,
                    height,
                    ..
                } if (*width - 16.0).abs() < 0.01 && *height > 0.0 => Some((*fill, *y, *height)),
                _ => None,
            })
            .collect();
        assert_eq!(bar_rects.len(), 6);
        assert_ne!(bar_rects[0].0, bar_rects[2].0);
        // The bottom axis is drawn before the zero baseline, so the last
        // horizontal 1px axis line is the zero line.
        let zero_y = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Polyline { points, stroke }
                    if stroke.width == 1.0
                        && points.len() == 2
                        && (points[0].x - points[1].x).abs() > 1.0
                        && (points[0].y - points[1].y).abs() < 0.01 =>
                {
                    Some(points[0].y)
                }
                _ => None,
            })
            .last()
            .unwrap();
        assert!(
            bar_rects[0].1 < zero_y,
            "positive bar should rise from zero"
        );
        assert!(
            bar_rects[3].1 >= zero_y,
            "negative bar should descend from zero"
        );

        let Chart::Xy(single) = parse_ok("fenced", "xy", "x, l:one\nA, 5\n") else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(single), measure);
        assert_inside(&layout);
        assert_eq!(
            layout
                .primitives
                .iter()
                .filter(|primitive| matches!(primitive, Primitive::Circle { radius, .. } if (*radius - 3.0).abs() < 0.01))
                .count(),
            1
        );
        assert!(text_primitives(&layout).contains(&"one"));
        assert!(!text_primitives(&layout).contains(&"l:one"));

        let Chart::Xy(zero) = parse_ok("fenced", "xy", "x, a\nA, 0\nB, 0\n") else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(zero), measure);
        assert_inside(&layout);
        let tick_labels: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Text { text, .. } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert!(tick_labels.contains(&"0"));
        assert!(!layout.primitives.iter().any(|primitive| matches!(
            primitive,
            Primitive::Rect {
                width,
                height,
                fill: Some(_),
                ..
            } if (*width - 16.0).abs() < 0.01 && *height > 0.0
        )));

        let Chart::Xy(large) = parse_ok(
            "fenced",
            "xy",
            "x, l:big, small\nA, 1.7e308, -8e307\nB, 5e307, 0\n",
        ) else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(large), measure);
        assert_inside(&layout);
        assert!(layout.primitives.iter().all(|primitive| {
            match primitive {
                Primitive::Rect {
                    x,
                    y,
                    width,
                    height,
                    ..
                } => x.is_finite() && y.is_finite() && width.is_finite() && height.is_finite(),
                Primitive::Polyline { points, .. } => points
                    .iter()
                    .all(|point| point.x.is_finite() && point.y.is_finite()),
                _ => true,
            }
        }));
        let texts = text_primitives(&layout);
        assert!(
            texts
                .iter()
                .any(|text| text.starts_with('0') || text.contains('e')),
            "{texts:?}"
        );
    }

    #[test]
    fn xy_legend_matches_series_colors_and_kinds() {
        let Chart::Xy(xy) = parse_ok("fenced", "xy", "x, bars, l:line, more\nA, 1, 2, 3\n") else {
            panic!()
        };
        let layout = layout_chart(&Chart::Xy(xy), measure);
        assert_inside(&layout);
        let texts = text_primitives(&layout);
        assert!(texts.contains(&"bars") && texts.contains(&"line") && texts.contains(&"more"));
        assert!(!texts.iter().any(|text| text.contains("l:")));
        // A one-row bar chart still shows its bar and the line series its
        // marker; the first bar's color must match the first legend swatch.
        let bar_colors: Vec<_> = layout
            .primitives
            .iter()
            .filter_map(|primitive| match primitive {
                Primitive::Rect {
                    width,
                    height,
                    fill: Some(fill),
                    ..
                } if (*width - 16.0).abs() < 0.01 && *height > 0.0 => Some(*fill),
                _ => None,
            })
            .collect();
        assert_eq!(bar_colors, [palette(0), palette(2)]);
        assert_eq!(
            layout
                .primitives
                .iter()
                .filter(|primitive| matches!(primitive, Primitive::Circle { radius, .. } if (*radius - 3.0).abs() < 0.01))
                .count(),
            1
        );
    }
}
