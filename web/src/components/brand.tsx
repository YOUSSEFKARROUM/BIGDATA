import { cn } from "@/lib/utils";

/** Un navire dans le cercle pointillé des mises en garde : le même signe que sur la carte. */
export function BrandMark({ className }: { className?: string }) {
  return (
    <svg viewBox="0 0 48 48" className={cn("size-12", className)} aria-hidden="true">
      <circle cx="24" cy="24" r="21" fill="none" stroke="var(--color-caution)" strokeWidth="2.5" strokeDasharray="7.6 5.59" />
      <path d="M24 9.5 32 34 24 29.5 16 34Z" fill="var(--color-ink)" />
    </svg>
  );
}

export function Brand() {
  return (
    <div className="flex items-center gap-3">
      <BrandMark className="shrink-0" />
      <div>
        <h1 className="font-chart text-[1.75rem] leading-none font-semibold tracking-[-0.02em]">Dark Fleet</h1>
        <p className="mt-1 font-chart text-[1.0625rem] leading-none text-vessel italic">Golfe de Finlande</p>
      </div>
    </div>
  );
}
