// The icons of the approved design (design/core.js), and sun and moon for the theme button.
const paths = {
  ws: "M2 4h12M2 8h12M2 12h7",
  co: "M6 2v3M10 2v3M4 5h8v3a4 4 0 0 1-8 0zM8 12v2",
  us: "M8 8a2.500 2.500 0 1 0 0-5 2.500 2.500 0 0 0 0 5M3 14c.4-2.700 2.300-4 5-4s4.600 1.300 5 4",
  au: "M5 3h8M5 8h8M5 13h8M2.500 3h.01M2.500 8h.01M2.500 13h.01",
  out: "M6 3H3v10h3M10 5l3 3-3 3M13 8H6",
  sun: "M8 5a3 3 0 1 0 0 6 3 3 0 0 0 0-6M8 1.500v1.500M8 13v1.500M1.500 8H3M13 8h1.500M3.400 3.400l1 1M11.600 11.600l1 1M12.600 3.400l-1 1M4.400 11.600l-1 1",
  moon: "M13.500 9.500A5.500 5.500 0 0 1 6.500 2.500a5.500 5.500 0 1 0 7 7z",
};

export type IconName = keyof typeof paths;

export const Icon = ({ name }: { name: IconName }) => (
  <svg className="mq-icon" viewBox="0 0 16 16" aria-hidden="true">
    <path d={paths[name]} />
  </svg>
);
