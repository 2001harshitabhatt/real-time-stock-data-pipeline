import { AsyncPipe, CurrencyPipe, DatePipe, DecimalPipe, NgClass } from '@angular/common';
import { HttpClient, provideHttpClient } from '@angular/common/http';
import { Component, inject } from '@angular/core';
import { bootstrapApplication } from '@angular/platform-browser';
import { catchError, forkJoin, interval, map, of, shareReplay, startWith, switchMap } from 'rxjs';

interface StockPrice {
  symbol: string;
  price: number | null;
  dayHigh: number | null;
  dayLow: number | null;
  openPrice: number | null;
  previousClose: number | null;
  volume: number | null;
  currency: string | null;
  exchange: string | null;
  source: string;
  eventTime: string;
  ingestedAt: string;
}

interface ArbitrageSignal {
  symbol: string;
  price: number | null;
  previousClose: number | null;
  changePercent: number | null;
  eventTime: string;
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [AsyncPipe, CurrencyPipe, DatePipe, DecimalPipe, NgClass],
  template: `
    <main class="shell">
      <header class="topbar">
        <div>
          <p class="eyebrow">Real-Time Market Pipeline</p>
          <h1>Live Stock Dashboard</h1>
          <p class="hero">Track the latest prices and arbitrage signals for key tech stocks. Data refreshes every 5 seconds automatically.</p>
        </div>
        <div class="status" [ngClass]="{ live: (viewModel$ | async)?.healthy }">
          <span></span>
          {{ (viewModel$ | async)?.healthy ? 'Live' : 'Waiting' }}
        </div>
      </header>

      @if (viewModel$ | async; as vm) {
        <section class="metrics">
          <article>
            <span>Symbols</span>
            <strong>{{ vm.prices.length }}</strong>
          </article>
          <article>
            <span>Signals</span>
            <strong>{{ vm.signals.length }}</strong>
          </article>
          <article>
            <span>Last Event</span>
            <strong>{{ vm.lastEventTime ? (vm.lastEventTime | date:'HH:mm:ss') : '-' }}</strong>
          </article>
          <article class="note-card">
            <span>Refresh Interval</span>
            <strong>5 seconds</strong>
          </article>
        </section>

        <section class="grid">
          <div class="panel prices-panel">
            <div class="panel-heading">
              <h2>Latest Prices</h2>
              <span>{{ vm.updatedAt | date:'mediumTime' }}</span>
            </div>
            <div class="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Symbol</th>
                    <th>Price</th>
                    <th>Open</th>
                    <th>High</th>
                    <th>Low</th>
                    <th>Volume</th>
                    <th>Event Time</th>
                  </tr>
                </thead>
                <tbody>
                  @for (price of vm.prices; track price.symbol) {
                    <tr>
                      <td class="symbol">{{ price.symbol }}</td>
                      <td>{{ price.price ?? 0 | currency:(price.currency || 'USD'):'symbol':'1.2-2' }}</td>
                      <td>{{ price.openPrice | number:'1.2-2' }}</td>
                      <td>{{ price.dayHigh | number:'1.2-2' }}</td>
                      <td>{{ price.dayLow | number:'1.2-2' }}</td>
                      <td>{{ price.volume | number }}</td>
                      <td>{{ price.eventTime | date:'shortTime' }}</td>
                    </tr>
                  } @empty {
                    <tr>
                      <td colspan="7" class="empty">No market events have landed yet.</td>
                    </tr>
                  }
                </tbody>
              </table>
            </div>
          </div>

          <aside class="panel signals-panel">
            <div class="panel-heading">
              <div>
                <h2>Arbitrage Signals</h2>
                <p class="panel-subtitle">Highest movers and potential opportunities.</p>
              </div>
            </div>
            <div class="signals">
              @for (signal of vm.signals; track signal.symbol) {
                <div class="signal-row">
                  <div>
                    <strong>{{ signal.symbol }}</strong>
                    <span>{{ signal.price | number:'1.2-2' }}</span>
                  </div>
                  <b [ngClass]="{ positive: (signal.changePercent ?? 0) >= 0, negative: (signal.changePercent ?? 0) < 0 }">
                    {{ signal.changePercent | number:'1.2-2' }}%
                  </b>
                </div>
              } @empty {
                <p class="empty compact">No signals yet.</p>
              }
            </div>
          </aside>
        </section>
      }
    </main>
  `,
})
class AppComponent {
  private readonly http = inject(HttpClient);

  readonly viewModel$ = interval(5000).pipe(
    startWith(0),
    switchMap(() =>
      forkJoin({
        prices: this.http.get<StockPrice[]>('/api/stocks/latest').pipe(catchError(() => of([]))),
        signals: this.http.get<ArbitrageSignal[]>('/api/arbitrage/signals').pipe(catchError(() => of([]))),
      }).pipe(
        map(({ prices, signals }) => ({
          prices,
          signals,
          healthy: prices.length > 0,
        })),
        catchError(() => of({ prices: [], signals: [], healthy: false }))
      )
    ),
    map((data) => ({
      ...data,
      updatedAt: new Date(),
      lastEventTime: data.prices
        .map((price) => price.eventTime)
        .sort()
        .at(-1),
    })),
    shareReplay({ bufferSize: 1, refCount: true })
  );
}

bootstrapApplication(AppComponent, {
  providers: [provideHttpClient()],
}).catch((error) => console.error(error));
