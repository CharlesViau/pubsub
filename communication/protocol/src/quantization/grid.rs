use super::ConfigurationError;
use std::ops::RangeInclusive;

#[derive(Debug, Clone, Copy)]
pub(super) struct QuantizationGrid {
    minimum: f32,
    maximum: f32,
    step: f64,
    last_code: u16,
    max_error: f64,
}

impl QuantizationGrid {
    pub(super) fn new(range: RangeInclusive<f32>, step: f64) -> Result<Self, ConfigurationError> {
        let (minimum, maximum) = range.into_inner();
        validate_range_and_step(minimum, maximum, step)?;
        let mut grid = Self {
            minimum,
            maximum,
            step,
            last_code: last_code_for(minimum, maximum, step)?,
            max_error: 0.0,
        };
        grid.max_error = grid.validate_levels()?;
        Ok(grid)
    }

    pub(super) fn contains(&self, value: f32) -> bool {
        (self.minimum..=self.maximum).contains(&value)
    }

    pub(super) fn last_code(&self) -> u16 {
        self.last_code
    }

    pub(super) fn max_error(&self) -> f64 {
        self.max_error
    }

    pub(super) fn reconstruct(&self, code: u16) -> f32 {
        if code == self.last_code {
            return self.maximum;
        }

        (f64::from(self.minimum) + f64::from(code) * self.step) as f32
    }

    pub(super) fn nearest_code(&self, value: f32) -> u16 {
        let position = (f64::from(value) - f64::from(self.minimum)) / self.step;
        let lower = (position as u16).min(self.last_code);
        let upper = lower.saturating_add(1).min(self.last_code);
        let lower_distance = (f64::from(value) - f64::from(self.reconstruct(lower))).abs();
        let upper_distance = (f64::from(self.reconstruct(upper)) - f64::from(value)).abs();

        if lower_distance < upper_distance {
            lower
        } else {
            upper
        }
    }

    fn validate_levels(&self) -> Result<f64, ConfigurationError> {
        let mut previous = f64::from(self.minimum);
        let mut largest_gap = 0.0_f64;
        for code in 1..=self.last_code {
            let value = f64::from(self.reconstruct(code));
            if value <= previous {
                return Err(ConfigurationError::InsufficientPrecision);
            }
            largest_gap = largest_gap.max(value - previous);
            previous = value;
        }

        Ok(largest_gap / 2.0)
    }
}

fn validate_range_and_step(
    minimum: f32,
    maximum: f32,
    step: f64,
) -> Result<(), ConfigurationError> {
    if !minimum.is_finite() || !maximum.is_finite() {
        return Err(ConfigurationError::NonFiniteRange);
    }
    if minimum >= maximum {
        return Err(ConfigurationError::InvalidRange);
    }
    if !step.is_finite() || step <= 0.0 {
        return Err(ConfigurationError::InvalidStep);
    }

    Ok(())
}

fn last_code_for(minimum: f32, maximum: f32, step: f64) -> Result<u16, ConfigurationError> {
    let span = f64::from(maximum) - f64::from(minimum);
    let intervals = (span / step).ceil().max(1.0);
    let maximum_intervals_before_endpoint_collapse = u32::from(u16::MAX) + 1;
    if intervals > f64::from(maximum_intervals_before_endpoint_collapse) {
        return Err(ConfigurationError::TooManyLevels);
    }

    let mut last_code = intervals as u32;
    let previous_level = (f64::from(minimum) + f64::from(last_code - 1) * step) as f32;
    if last_code > 1 && previous_level == maximum {
        last_code -= 1;
    }

    u16::try_from(last_code).map_err(|_| ConfigurationError::TooManyLevels)
}
