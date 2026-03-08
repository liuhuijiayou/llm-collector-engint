import { Sun, Moon, Monitor } from "lucide-react";
import { Button } from "@/components/ui/button";

type Theme = "dark" | "light" | "system";

const icons = {
  dark: Moon,
  light: Sun,
  system: Monitor,
} as const;

const next: Record<Theme, Theme> = {
  dark: "light",
  light: "system",
  system: "dark",
};

export function ThemeToggle({ theme, setTheme }: { theme: Theme; setTheme: (t: Theme) => void }) {
  const Icon = icons[theme];
  return (
    <Button
      variant="ghost"
      size="icon"
      className="h-8 w-8"
      onClick={() => setTheme(next[theme])}
      title={`Theme: ${theme}`}
    >
      <Icon className="h-4 w-4" />
    </Button>
  );
}
