import { render } from "@testing-library/react";
import type { ReactNode } from "react";

import { TooltipProvider } from "@/components/ui/tooltip";

/** Renders `ui` with the providers shadcn's sidebar needs (tooltips). */
export function renderWithUi(ui: ReactNode) {
  return render(<TooltipProvider>{ui}</TooltipProvider>);
}
