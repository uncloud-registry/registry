"use client";

import { createContext } from "react";

// Lets the registry page report the loaded registry's slug to the top bar,
// so the switcher label needs no extra request.
export const RegistryLabelContext = createContext<(slug: string | null) => void>(() => undefined);
