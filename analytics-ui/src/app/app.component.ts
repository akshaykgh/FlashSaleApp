import { AsyncPipe, DatePipe, DecimalPipe, KeyValuePipe, NgClass } from '@angular/common';
import { Component } from '@angular/core';
import { AnalyticsService } from './analytics.service';
import { AnalyticsSnapshot, EventSample, FraudDecisionSample } from './analytics.models';

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [AsyncPipe, DatePipe, DecimalPipe, KeyValuePipe, NgClass],
  templateUrl: './app.component.html',
  styleUrl: './app.component.css'
})
export class AppComponent {
  readonly snapshot$ = this.analytics.snapshot$;

  constructor(private readonly analytics: AnalyticsService) {}

  decisionRows(snapshot: AnalyticsSnapshot) {
    const values = [
      { label: 'Allow', value: snapshot.fraudAllowed, className: 'allow' },
      { label: 'Delay', value: snapshot.fraudDelayed, className: 'delay' },
      { label: 'Reject', value: snapshot.fraudRejected, className: 'reject' },
      { label: 'Throttle', value: snapshot.fraudThrottled, className: 'throttle' }
    ];
    const max = Math.max(...values.map((item) => item.value), 1);
    return values.map((item) => ({ ...item, width: `${Math.max(4, (item.value / max) * 100)}%` }));
  }

  eventTypeClass(event: EventSample): string {
    return event.eventType.replace(/([a-z])([A-Z])/g, '$1-$2').toLowerCase();
  }

  fraudScoreClass(sample: FraudDecisionSample): string {
    if (sample.score >= 0.82) {
      return 'risk-high';
    }
    if (sample.score >= 0.55) {
      return 'risk-medium';
    }
    return 'risk-low';
  }

  eventCountWidth(value: number, snapshot: AnalyticsSnapshot): string {
    const max = Math.max(...Object.values(snapshot.eventCounts), 1);
    return `${Math.max(3, (value / max) * 100)}%`;
  }
}
