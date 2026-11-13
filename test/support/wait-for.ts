/**
 * Runs the check until it passes or the timeout runs out, then throws the last failure. Stands in for
 * Vitest's vi.waitFor, which Jest does not have.
 */
export async function waitFor(check: () => void | Promise<void>, { timeout = 5_000, interval = 100 } = {}): Promise<void> {
  const deadline = Date.now() + timeout;
  for (;;) {
    try {
      await check();
      return;
    } catch (error) {
      if (Date.now() >= deadline) throw error;
      await new Promise((resolve) => setTimeout(resolve, interval));
    }
  }
}
