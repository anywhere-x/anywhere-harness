/** Identity of an unread row in the observed inbox. */
export function inboxNodeKey(arrival: number): string {
  return `inbox:${arrival}`;
}
