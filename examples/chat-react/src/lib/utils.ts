import { type ClassValue, clsx } from "clsx";
import { twMerge } from "tailwind-merge";

export function cn(...inputs: ClassValue[]) {
  return twMerge(clsx(inputs));
}

// True when the app is embedded in a cross-origin iframe (e.g. the Jazz
// homepage). Same-origin iframes (e.g. vitest browser mode) are not treated
// as embedded so the full UI is available during tests.
export const inIframe = (() => {
  if (typeof window === "undefined") return false;
  if (window.self === window.top) return false;
  try {
    void window.parent.document;
    return false;
  } catch {
    return true;
  }
})();

const animals = [
  "elephant",
  "penguin",
  "giraffe",
  "octopus",
  "kangaroo",
  "dolphin",
  "cheetah",
  "koala",
  "platypus",
  "pangolin",
  "rhinoceros",
  "zebra",
  "lion",
  "tiger",
  "otter",
  "sloth",
  "capybara",
  "quokka",
  "lemur",
  "meerkat",
  "wombat",
  "hedgehog",
  "armadillo",
  "seal",
  "manatee",
  "narwhal",
  "beluga",
  "orca",
  "walrus",
  "fox",
  "alpaca",
  "llama",
  "tapir",
  "okapi",
];

export function getRandomUsername() {
  return `Anonymous ${animals[Math.floor(Math.random() * animals.length)]}`;
}

/** Clear Jazz auth state and reload. Jazz 2 has no useLogOut hook yet. */
export function logOut() {
  for (let i = localStorage.length - 1; i >= 0; i--) {
    const key = localStorage.key(i);
    if (key?.startsWith("jazz")) localStorage.removeItem(key);
  }
  window.location.reload();
}
