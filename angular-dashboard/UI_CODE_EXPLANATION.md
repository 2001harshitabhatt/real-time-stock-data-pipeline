Angular Dashboard Code Explanation
=================================

This file explains the structure and behavior of the Angular dashboard in `angular-dashboard/src/main.ts` and the related styling in `angular-dashboard/src/styles.css`.

1. Overview
-----------
The dashboard is a standalone Angular application built with Angular 18. It uses a single root component defined in `main.ts` and no Angular module files. The app fetches live data from the backend every 5 seconds and renders:
- latest stock prices
- arbitrage signals
- a live status indicator
- summary metrics

2. Component Structure
----------------------
The root component is defined in `main.ts` using `@Component({ ... })`.

Key parts:
- `selector: 'app-root'`
- `standalone: true`
- `imports: [AsyncPipe, CurrencyPipe, DatePipe, DecimalPipe, NgClass]`
- `template`: inline HTML template for the UI

3. Data Interfaces
------------------
Two TypeScript interfaces describe the expected API data shapes:
- `StockPrice`
- `ArbitrageSignal`

Fields include symbol, price, open price, high, low, volume, currency, event time, and change percent.

4. Data Fetching and ViewModel
------------------------------
The component uses the `HttpClient` to fetch data from the backend.

The observable `viewModel$` is built like this:
- `interval(5000)` emits every 5 seconds
- `startWith(0)` triggers an immediate first load
- `switchMap(...)` calls two API endpoints in sequence:
  - `/api/stocks/latest`
  - `/api/arbitrage/signals`
- `catchError(...)` returns a fallback empty state when either request fails
- `map(...)` computes:
  - `updatedAt`: current local timestamp
  - `lastEventTime`: latest `eventTime` across fetched prices
- `shareReplay({ bufferSize: 1, refCount: true })` caches the latest view model for template reuse

5. Template Rendering
---------------------
The template uses an Angular standalone component approach with conditional content via `@if`.

Header:
- shows the app title and a status badge
- status badge uses `[ngClass]` to switch the `live` class when API calls succeed

Metrics:
- Symbols count
- Signals count
- Last Event time
- Refresh interval note card

Main panels:
- Prices table
  - Columns: Symbol, Price, Open, High, Low, Volume, Event Time
  - Uses `currency` and `number` pipes for formatting
  - Displays a fallback row when no data is available
- Signals panel
  - Shows each symbol and change percent
  - Uses dynamic classes `positive` and `negative`

6. Styling
----------
`src/styles.css` provides a modern light UI with improved spacing and visual hierarchy.

Main design patterns:
- `:root` sets global font and background
- `.shell` provides page padding
- `.topbar` defines the header layout
- `.hero` adds a descriptive subheading
- `.status` badge shows live state with rounded pill styling
- `.metrics` cards use a grid layout and subtle shadowing
- `.grid` splits the page into the main prices panel and the signals sidebar
- Table and signal rows use border, padding, and background improvements

Responsive behavior:
- the layout is already designed to support narrower screens with overflow
- tables can scroll horizontally inside `.table-wrap`

7. Build and Run
----------------
Commands for the app:
- `npm install --ignore-scripts`
- `npm run build`
- `npm start`

The Docker build uses `ng build` to produce a production-ready build in `dist/stock-market-dashboard`.

8. Deployment Notes
-------------------
For the app to work correctly, it expects the backend API to be available at `/api/stocks/latest` and `/api/arbitrage/signals` on the same host or proxy.

The Docker service in `docker-compose.yml` proxies port `4200` to the compiled dashboard served by Nginx.

9. Key Improvements Made
------------------------
Recently, the UI was improved with:
- a stronger title and hero paragraph
- a refresh interval note card
- larger, cleaner panels with rounded corners and shadows
- improved status badge styling
- clearer signal panel heading and subtitle
- better table width and responsive layout handling

If you want, I can also add a second file that documents each component property and the exact API contract in more detail.
