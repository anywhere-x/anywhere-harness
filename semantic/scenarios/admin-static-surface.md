---
id: admin-static-surface
title: The static surface of the admin console
proves: [AM-02, AM-03]
edge: [服务接口：静态路径伪造或页面展示恶意名称]
---

English | [中文](admin-static-surface.zh.md)

## Given

The standalone admin page uses the real admin service and a synthetic temporary deployment. Browser acceptance uses a non-secure context with HTTP explicitly enabled.

## When

1. Request the admin page, the two actual static assets and non-allowlisted paths with directory traversal, checking the cache and CSP response headers.
2. Log in as admin, use the menu to open product management and create a product whose name contains HTML characters, confirming the first private key appears and the raw private key is not recorded.
3. Simulate a lost response after a create request is submitted, and check the console automatically verifies the receipt; when the first verification also fails, retry the same operation.
4. Check product management and the audit log with only one page. Then complete three pages of records in the temporary database, paging back and forth with the page numbers and arrows of the two tables respectively, and in a 360px window use the keyboard to select an already-visited page. Simulate a paging request failure and retry.
5. Refresh, log out or leave the page, then query the product and the original request receipt.

## Then

- Only the exact allowlisted assets are readable, other paths are rejected; the responses are no-store, nosniff, and CSP forbids inline/eval and external frames.
- The product name is displayed as plain text, and creation requires filling in only the product name. The private key is shown only at first delivery, can be saved by the user on their own initiative, and does not enter browser storage.
- The page automatically uses the same request id to verify and retry an already-submitted operation. No second product appears, and the receipt has no private key.
- The column headers and data rows of both tables sit within the same table. At 360px, horizontal scrolling happens inside the table, and the page has no horizontal overflow.
- A single page collapses the pagination bar. Multiple pages show reachable page numbers and arrows, highlight the current page, and disable the corresponding arrow at the first and last boundaries. Selecting a page number or arrow uses the corresponding cursor returned by the interface, records on the pages do not overlap, and returning to an already-visited page restores the row order. On a paging failure the page keeps the current page number and rows.
- Leaving the page, refreshing and logging out clear the private-key display, and the old key cannot be obtained again by refreshing.
