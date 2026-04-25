import { HttpClient } from '@angular/common/http';
import { Injectable } from '@angular/core';
import { Observable, timer, switchMap, shareReplay } from 'rxjs';
import { AnalyticsSnapshot } from './analytics.models';

@Injectable({ providedIn: 'root' })
export class AnalyticsService {
  readonly snapshot$: Observable<AnalyticsSnapshot> = timer(0, 2000).pipe(
    switchMap(() => this.http.get<AnalyticsSnapshot>('/analytics/snapshot')),
    shareReplay({ bufferSize: 1, refCount: true })
  );

  constructor(private readonly http: HttpClient) {}
}
