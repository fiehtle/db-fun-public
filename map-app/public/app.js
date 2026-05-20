// Style is served through our own proxy so glyphs resolve reliably from
// OpenFreeMap while the client customizes the visual treatment.
const MAP_STYLE_URL = '/api/map-style';

const GERMANY_VIEW = {
  center: [10.4515, 51.1657],
  defaultZoom: 5.7,
  bounds: [
    [5.8663, 47.2701],
    [15.0419, 55.0581]
  ]
};

// Light, Google-Maps-like treatment on top of OpenFreeMap's bright style.
const GM = {
  background: '#f0f0f0',
  water: '#a8d8e8',
  waterway: '#a8d8e8',
  park: '#c8eeda',
  wood: '#b8d8b8',
  sand: '#efe8c8',
  roadCasing: '#e0e0e0',
  minorCasing: '#e0e0e0',
  majorRoad: '#fff4c6',
  motorway: '#ffdaa6',
  roadArea: '#eeeeee',
  building: '#ebe8e4',
  boundary: '#9e9e9e',
  label: '#2f3034',
  roadLabel: '#5f646b',
  waterLabel: '#4d7f98',
  labelHalo: '#ffffff'
};

const WATERWAY_LAYERS = [
  'waterway_tunnel', 'waterway-other', 'waterway-other-intermittent',
  'waterway-stream-canal', 'waterway-stream-canal-intermittent',
  'waterway-river', 'waterway-river-intermittent', 'ferry'
];

const PARK_LAYERS = ['park', 'landcover-grass', 'landcover-grass-park'];

const ROAD_CASING_LAYERS = [
  'highway-motorway-link-casing', 'highway-link-casing',
  'highway-secondary-tertiary-casing', 'highway-primary-casing',
  'highway-trunk-casing', 'highway-motorway-casing',
  'tunnel-motorway-link-casing', 'tunnel-link-casing',
  'tunnel-secondary-tertiary-casing', 'tunnel-trunk-primary-casing',
  'tunnel-motorway-casing', 'bridge-motorway-link-casing',
  'bridge-link-casing', 'bridge-secondary-tertiary-casing',
  'bridge-trunk-primary-casing', 'bridge-motorway-casing'
];

const MINOR_CASING_LAYERS = [
  'highway-minor-casing', 'tunnel-minor-casing', 'bridge-minor-casing'
];

const MAJOR_ROAD_LAYERS = [
  'highway-link', 'highway-secondary-tertiary', 'highway-primary',
  'highway-trunk', 'bridge-link', 'bridge-secondary-tertiary',
  'bridge-trunk-primary', 'tunnel-link', 'tunnel-secondary-tertiary',
  'tunnel-trunk-primary'
];

const MOTORWAY_LAYERS = [
  'highway-motorway-link', 'highway-motorway',
  'bridge-motorway-link', 'bridge-motorway',
  'tunnel-motorway-link', 'tunnel-motorway'
];

const BOUNDARY_LAYERS = ['boundary_2', 'boundary_3', 'boundary_disputed'];

let map = null;

function setPaint(id, property, value) {
  if (map.getLayer(id)) map.setPaintProperty(id, property, value);
}

function applyGoogleMapsColors() {
  setPaint('background', 'background-color', GM.background);

  setPaint('water', 'fill-color', GM.water);
  setPaint('water-intermittent', 'fill-color', GM.water);
  for (const id of WATERWAY_LAYERS) setPaint(id, 'line-color', GM.waterway);

  for (const id of PARK_LAYERS) setPaint(id, 'fill-color', GM.park);
  setPaint('landcover-wood', 'fill-color', GM.wood);
  setPaint('landcover-sand', 'fill-color', GM.sand);

  for (const id of ROAD_CASING_LAYERS) setPaint(id, 'line-color', GM.roadCasing);
  for (const id of MINOR_CASING_LAYERS) setPaint(id, 'line-color', GM.minorCasing);
  for (const id of MAJOR_ROAD_LAYERS) setPaint(id, 'line-color', GM.majorRoad);
  for (const id of MOTORWAY_LAYERS) setPaint(id, 'line-color', GM.motorway);

  for (const id of BOUNDARY_LAYERS) {
    setPaint(id, 'line-color', GM.boundary);
    setPaint(id, 'line-opacity', 0.65);
  }

  setPaint('road_area_pier', 'fill-color', GM.background);
  setPaint('road_pier', 'line-color', GM.background);
  setPaint('highway-area', 'fill-color', GM.roadArea);
  setPaint('building', 'fill-color', GM.building);
  setPaint('building-top', 'fill-color', GM.building);
}

function labelColorFor(layerId) {
  if (layerId.includes('water')) return GM.waterLabel;
  if (layerId.includes('highway') || layerId.includes('road_shield')) return GM.roadLabel;
  return GM.label;
}

function applyBaseLabelStyle() {
  const layers = map.getStyle().layers || [];

  for (const layer of layers) {
    if (layer.type !== 'symbol' || !map.getLayer(layer.id)) continue;
    if (!layer.layout || !layer.layout['text-field']) continue;

    map.setLayoutProperty(layer.id, 'text-font', ['Noto Sans Regular']);
    map.setPaintProperty(layer.id, 'text-color', labelColorFor(layer.id));
    map.setPaintProperty(layer.id, 'text-halo-color', GM.labelHalo);
    map.setPaintProperty(layer.id, 'text-halo-width', 2);
    map.setPaintProperty(layer.id, 'text-halo-blur', 0);
  }
}

function setupMapStyle() {
  if (!map || !map.isStyleLoaded()) return;
  applyGoogleMapsColors();
  applyBaseLabelStyle();
}

function fitGermany() {
  map.fitBounds(GERMANY_VIEW.bounds, {
    padding: { top: 72, right: 36, bottom: 36, left: 36 },
    duration: 0
  });
}

async function initMap() {
  map = new maplibregl.Map({
    container: 'map',
    style: MAP_STYLE_URL,
    center: GERMANY_VIEW.center,
    zoom: GERMANY_VIEW.defaultZoom,
    minZoom: 5,
    maxZoom: 15,
    renderWorldCopies: false,
    attributionControl: false
  });

  window.__dbFunMap = map;

  map.addControl(new maplibregl.NavigationControl({ showCompass: false }), 'top-right');

  map.on('load', () => {
    setupMapStyle();
    fitGermany();
  });
}

initMap().catch((err) => console.error('DB Delay Map init failed:', err));
