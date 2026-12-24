# SQL functions for statistics, time series, matrices, 3D, text and machine learning

A vector is a list, `[1, 2, 3]`; a matrix is a list of rows, `[[1, 2], [3, 4]]`. `array_agg([x, y] ORDER BY date)` makes a matrix of query rows. A result that doesn't exist is NULL. `name=value` arguments are optional.

## descriptive statistics
- `describe(x)`: All in one: count, missing, distinct, zeros, mean, stddev, min, p01, p25, median, p75, p99, max, skewness, kurtosis, outliers. One value: describe(x)['median']
- `skewness(x)`: Asymmetry: above 0 = long tail of high values
- `excess_kurtosis(x)`: Excess kurtosis: above 0 = more extreme values than a normal distribution
- `jarque_bera(x)`: Test of a normal distribution: above 6 is unlikely to be normal
- `iqr(x)`: Range of the middle half
- `median_abs_dev(x)`: Median distance from the median
- `coef_variation(x)`: Standard deviation / mean
- `std_error(x)`: Standard error of the mean
- `trimmed_mean(x, share=0.1)`: Mean without the lowest and highest share
- `winsorized_mean(x, share=0.1)`: Mean with the lowest and highest share pulled in
- `geometric_mean(x)`: n-th root of the product; NULL unless all are positive
- `harmonic_mean(x)`: n / sum(1/x); NULL unless all are positive
- `gini(x)`: Concentration: 0 = all equal, near 1 = one has everything
- `histogram_entropy(x, bins=20)`: Entropy of a histogram, 0 (one bin) to 1 (even)
- `outlier_count(x, k=1.5)`: Values more than k interquartile ranges outside the quartiles
- `zero_share(x)`: Share of values that are 0
- `missing_share(x)`: Share of rows that are NULL or NaN
- `is_constant(x)`: 1 if there is no variance, else 0
- `mode(x)`: Most frequent value; the smallest if there are several
- `spread(x)`: Largest - smallest

## time series (aggregate)
- `integral(x, time, unit=1)`: Area under the line, per unit seconds
- `time_weighted_avg(x, time)`: Average weighted by how long each value lasts
- `selector_first(x, time)`: Earliest point: ['value'] and ['time']
- `selector_last(x, time)`: Latest point: ['value'] and ['time']
- `selector_min(x, time)`: Lowest point: ['value'] and ['time']
- `selector_max(x, time)`: Highest point: ['value'] and ['time']

## time series (window)
- `derivative(x, time, unit=1) OVER (...)`: Change per unit seconds (86400 = per day)
- `non_negative_derivative(x, time, unit=1) OVER (...)`: derivative, NULL where the value falls
- `difference(x) OVER (...)`: Change from the previous value
- `non_negative_difference(x) OVER (...)`: difference, NULL where the value falls
- `elapsed(time, unit=1) OVER (...)`: Time since the previous row, in units of unit seconds
- `cumulative_sum(x) OVER (...)`: Running total
- `increase(x) OVER (...)`: Running total of a counter that may restart at 0
- `moving_average(x, n=5) OVER (...)`: Mean of the last n values
- `state_count(x) OVER (...)`: Rows in a row for which a condition holds, else -1: state_count(close > open)
- `state_duration(x, time, unit=1) OVER (...)`: How long a condition has held, in units of unit seconds, else -1
- `locf(x) OVER (...)`: Fill NULL with the last value before it
- `interpolate(x, time) OVER (...)`: Fill NULL on the line between its neighbours

## vector
- `vec_dot(x[], y[])`: Dot product
- `vec_norm(x[], p=2)`: Length; p = 1 for the sum of absolute values
- `vec_unit(x[])`: Scaled to length 1
- `vec_add(x[], y[])`: x + y
- `vec_sub(x[], y[])`: x - y
- `vec_mul(x[], y[])`: Element by element
- `vec_scale(x[], k)`: k * x
- `vec_cosine(x[], y[])`: Cosine similarity, -1 to 1
- `vec_angle(x[], y[])`: Angle in radians
- `vec_distance(x[], y[], p=2)`: Distance; p = 1 for Manhattan
- `vec_project(x[], onto[])`: Projection of x onto a vector
- `vec_sum(x[])`: Sum
- `vec_mean(x[])`: Mean
- `vec_stddev(x[])`: Sample standard deviation
- `vec_argmax(x[])`: Position of the largest element, from 1
- `vec_outer(x[], y[])`: Outer product

## matrix
- `mat_mul(a[][], b[][])`: Matrix product
- `mat_vec(a[][], x[])`: Matrix times vector
- `mat_add(a[][], b[][])`: Sum
- `mat_scale(a[][], k)`: k * A
- `mat_transpose(a[][])`: Transpose
- `mat_identity(n)`: Identity matrix
- `mat_diag(x[])`: Matrix with x on the diagonal
- `mat_diagonal(a[][])`: Diagonal
- `mat_trace(a[][])`: Sum of the diagonal
- `mat_det(a[][])`: Determinant
- `mat_rank(a[][])`: Rank
- `mat_inverse(a[][])`: Inverse; NULL if singular
- `mat_pinv(a[][])`: Moore-Penrose pseudo-inverse
- `mat_solve(a[][], b[])`: x with A x = b
- `mat_lstsq(a[][], b[])`: Least-squares x for A x = b (regression coefficients)
- `mat_norm(a[][])`: Frobenius norm
- `mat_condition(a[][])`: Condition number
- `mat_exp(a[][])`: Matrix exponential
- `mat_cholesky(a[][])`: Lower L with L L' = A; NULL unless positive definite
- `eigenvalues(a[][])`: Eigenvalues, largest first (real parts if complex)
- `eigenvalues_im(a[][])`: Imaginary parts, in the order of eigenvalues()
- `eigenvectors(a[][])`: Unit eigenvectors of a symmetric matrix, one per row, in the order of eigenvalues()
- `eigenvector(a[][], n=1)`: The n-th eigenvector of a symmetric matrix
- `spectral_radius(a[][])`: Largest absolute eigenvalue
- `svd_values(a[][])`: Singular values, largest first
- `svd_u(a[][])`: U of A = U S V'
- `svd_vt(a[][])`: V' of A = U S V'
- `qr_q(a[][])`: Q of A = Q R
- `qr_r(a[][])`: R of A = Q R
- `col_means(rows[][])`: Mean of each column
- `cov_matrix(rows[][])`: Covariance of the columns: cov_matrix(array_agg([x, y]))
- `corr_matrix(rows[][])`: Correlation of the columns
- `pca_variance(rows[][])`: Share of variance per principal component
- `pca_components(rows[][])`: Principal components, one per row
- `pca_scores(rows[][], k=2)`: Rows projected on the first k components
- `mahalanobis(x[], mean[], cov[][])`: Distance in units of the covariance
- `portfolio_variance(weights[], cov[][])`: w' C w
- `min_variance_weights(cov[][])`: Fully invested portfolio with the least variance (short sales allowed)
- `max_sharpe_weights(cov[][], mean[])`: Tangency portfolio (short sales allowed)

## calculus
- `evaluate(f text, p[])`: Value of a formula in x, y, z: evaluate('x^2 + sin(y)', [1, 2])
- `deriv(f text, x, order=1)`: Derivative of a formula at x, exact: deriv('x^2 * ln(x)', 2)
- `limit_of(f text, x, side=0)`: Limit at x, which may be 'Infinity'; side -1 = from below, 1 = from above. NULL if there is none
- `find_root(f text, a, b)`: x in a..b where the formula is 0; it must change sign
- `find_minimum(f text, a, b)`: x in a..b where the formula is lowest
- `find_maximum(f text, a, b)`: x in a..b where the formula is highest
- `integral_of(f text, a, b)`: Definite integral; the limits may be 'Infinity'. NULL if it diverges
- `taylor(f text, x, n=5)`: Taylor coefficients at x, lowest power first, for polyval(c, dx)
- `series_sum(f text, a, b)`: Sum over the whole numbers x = a..b
- `ode_solve(f text, x0, y0, x1, steps=1000)`: y(x1) for y' = f(x, y) with y(x0) = y0 (Runge-Kutta)
- `gradient_at(f text, p[])`: Gradient at the point [x, y, z]
- `directional_derivative(f text, p[], direction[])`: Slope at p in a direction (any length)
- `hessian_at(f text, p[])`: Second derivatives; their eigenvalues tell a minimum (all > 0) from a saddle
- `laplacian(f text, p[])`: Sum of the second derivatives
- `jacobian(field text[], p[])`: Derivatives of a vector field: jacobian(['x*y', 'x^2'], [1, 2])
- `divergence(field text[], p[])`: Divergence of a vector field
- `curl(field text[], p[])`: Curl of a vector field with 3 components
- `arc_length(curve text[], a, b)`: Length of a curve: arc_length(['cos(t)', 'sin(t)'], 0, 1)
- `curvature_at(curve text[], t)`: Curvature of a curve at t (1 / radius)
- `line_integral(field text[], curve text[], a, b)`: Work of a vector field along a curve in t
- `double_integral(f text, x0, x1, y0 text, y1 text)`: Over x0..x1 and y0..y1, which may depend on x: double_integral('x*y', 0, 1, '0', 'x')
- `triple_integral(f text, x0, x1, y0 text, y1 text, z0 text, z1 text)`: Also over z0..z1, which may depend on x and y

## calculus (samples)
- `gradient(y[], x[])`: Slope at every sample (as NumPy)
- `trapezoid(y[], x[])`: Integral of samples
- `cumulative_trapezoid(y[], x[])`: Running integral of samples, from 0
- `interp(x, xs[], ys[])`: Linear interpolation; NULL outside
- `polyfit(x[], y[], degree=1)`: Polynomial by least squares, lowest power first
- `polyval(c[], x)`: Value of the polynomial c[1] + c[2] x + c[3] x^2 ...
- `poly_derivative(c[])`: Coefficients of the derivative
- `poly_integral(c[])`: Coefficients of the antiderivative, constant 0
- `poly_roots(c[])`: Real roots, smallest first

## probability
- `normal_pdf(x, mean=0, sd=1)`: Density of the normal distribution
- `normal_cdf(x, mean=0, sd=1)`: Probability of a value up to x
- `normal_quantile(p, mean=0, sd=1)`: Value below which a share p lies: normal_quantile(0.975) = 1.96
- `lognormal_pdf(x, mu, sigma)`: Density; mu and sigma are of ln(x)
- `lognormal_cdf(x, mu, sigma)`: Probability of a value up to x
- `t_pdf(x, df)`: Density of Student's t
- `t_cdf(x, df)`: Probability of a value up to x
- `t_quantile(p, df)`: Quantile of Student's t
- `chi2_cdf(x, df)`: Chi-squared: probability of a value up to x
- `chi2_quantile(p, df)`: Quantile of chi-squared
- `f_cdf(x, df1, df2)`: F distribution: probability of a value up to x
- `exponential_pdf(x, rate)`: Density of the exponential distribution
- `exponential_cdf(x, rate)`: Probability of a value up to x
- `gamma_cdf(x, shape, rate)`: Gamma distribution: probability of a value up to x
- `beta_cdf(x, a, b)`: Beta distribution: probability of a value up to x
- `binomial_pmf(k, n, p)`: Chance of exactly k successes in n tries
- `binomial_cdf(k, n, p)`: Chance of at most k successes in n tries
- `poisson_pmf(k, rate)`: Chance of exactly k events
- `poisson_cdf(k, rate)`: Chance of at most k events
- `combinations(n, k)`: Ways to choose k of n
- `permutations(n, k)`: Ways to arrange k of n
- `gamma_function(x)`: Gamma function; (n-1)! for whole n
- `ln_gamma(x)`: Logarithm of the gamma function
- `beta_function(a, b)`: Beta function
- `erf(x)`: Error function
- `bayes(prior, true_positive, false_positive)`: Probability after a positive result

## statistical test
- `mean_interval(x[], confidence=0.95)`: Confidence interval of the mean: [low, high]
- `t_test(x[], mean=0)`: Is the mean different? [t, p-value]
- `t_test_2(x[], y[])`: Do two samples have different means? Welch's [t, p-value]
- `corr_test(x[], y[])`: Pearson correlation: [r, p-value]
- `spearman(x[], y[])`: Rank correlation, -1 to 1
- `kendall(x[], y[])`: Kendall's tau-b, -1 to 1 (at most 20000 pairs)
- `chi2_test(observed[], expected[])`: Do counts fit what is expected? [chi-squared, p-value]
- `independence_test(table[][])`: Are rows and columns of a table of counts independent? [chi-squared, p-value]
- `anova(groups[][])`: Do groups (one per row) have different means? [F, p-value]
- `mann_whitney(x[], y[])`: Does one sample tend to be larger? Any distribution: [U, p-value]
- `ks_test(x[], y[])`: Do two samples have the same distribution? Kolmogorov-Smirnov [D, p-value]
- `autocorrelation(x[], lags=10)`: Correlation with itself 1, 2, ... steps earlier
- `ljung_box(x[], lags=10)`: Is there any autocorrelation? [Q, p-value]
- `dickey_fuller(x[])`: Unit root (no lags, with constant): below -2.86 = stationary at 5%

## option pricing
- `bs_price(spot, strike, years, rate, volatility, type text)`: Black-Scholes price of a European option; type 'call' or 'put'
- `bs_greeks(spot, strike, years, rate, volatility, type text)`: [delta, gamma, vega per 1%, theta per day, rho per 1%]
- `implied_volatility(price, spot, strike, years, rate, type text)`: Volatility that gives the price; NULL if none does

## 3d
- `cross_product(a[], b[])`: Vector perpendicular to both
- `triple_product(a[], b[], c[])`: a . (b x c): signed volume of the box
- `rotate_3d(v[], axis[], angle)`: Rotate around an axis by an angle in radians
- `to_spherical(v[])`: [x, y, z] to [r, polar angle, azimuth]
- `from_spherical(v[])`: [r, polar angle, azimuth] to [x, y, z]
- `to_cylindrical(v[])`: [x, y, z] to [radius, angle, z]
- `from_cylindrical(v[])`: [radius, angle, z] to [x, y, z]
- `triangle_area(a[], b[], c[])`: Area of a triangle
- `triangle_normal(a[], b[], c[])`: Unit normal of a triangle
- `tetrahedron_volume(a[], b[], c[], d[])`: Volume of a tetrahedron
- `centroid(points[][])`: Mean point
- `path_length(points[][])`: Length of the path through the points
- `plane_fit(points[][])`: Best plane [a, b, c, d]: a x + b y + c z = d, unit normal
- `plane_distance(point[], plane[])`: Signed distance of a point to a plane from plane_fit
- `line_distance(point[], a[], b[])`: Distance of a point to the line through a and b
- `surface_fit(points[][])`: Quadratic surface z = f(x, y) by least squares; pass the result to surface_*
- `surface_z(surface[], x, y)`: Height of the fitted surface
- `surface_gradient(surface[], x, y)`: [dz/dx, dz/dy]
- `surface_curvature(surface[], x, y)`: [Gaussian, mean] curvature
- `interpolate_3d(points[][], x, y, power=2)`: z at (x, y) by inverse-distance weighting

## neural network
- `sigmoid(x)`: 1 / (1 + e^-x)
- `relu(x)`: max(x, 0)
- `leaky_relu(x, slope=0.01)`: x, or slope * x below 0
- `elu(x, alpha=1)`: Exponential linear unit
- `gelu(x)`: Gaussian error linear unit (tanh form)
- `swish(x)`: x * sigmoid(x)
- `softplus(x)`: ln(1 + e^x)
- `softmax(x[])`: Probabilities adding up to 1
- `dense_layer(weights[][], x[], bias[])`: W x + b: one layer of a neural network

## machine learning
- `standardize(x[])`: Mean 0, standard deviation 1
- `min_max_scale(x[])`: Scaled to 0..1
- `one_hot(class, classes)`: Class (from 1) as a vector of 0 and 1
- `kmeans(rows[][], k)`: Centres of k clusters, one per row
- `nearest_cluster(x[], centres[][])`: Number (from 1) of the nearest centre
- `holt_winters(x[], n, season=0)`: Forecast of the next n values, with trend and season (values per cycle)

## metric
- `mse(actual[], predicted[])`: Mean squared error
- `rmse(actual[], predicted[])`: Root mean squared error
- `mae(actual[], predicted[])`: Mean absolute error
- `r2_score(actual[], predicted[])`: Share of variance explained; 0 = no better than the mean
- `huber_loss(actual[], predicted[], delta=1)`: Squared near 0, linear beyond delta
- `log_loss(actual[], probability[])`: Cross-entropy for 0/1 classes
- `accuracy(actual[], predicted[])`: Share classified correctly (threshold 0.5)
- `precision_score(actual[], predicted[])`: Predicted positives that are positive
- `recall_score(actual[], predicted[])`: Positives that were found
- `f1_score(actual[], predicted[])`: Harmonic mean of precision and recall
- `auc(actual[], score[])`: Area under the ROC curve; 0.5 = guessing
- `confusion_matrix(actual[], predicted[])`: [[TN, FP], [FN, TP]]

## text
- `tokens(text text)`: Lower-case words
- `keywords(text text)`: Words without stop words such as `the`
- `stems(text text)`: Word stems without stop words: rising, rises -> rise
- `ngrams(text text, n=2)`: Groups of n consecutive words
- `word_count(text text)`: Number of words
- `sentence_count(text text)`: Number of sentences
- `lexical_diversity(text text)`: Different words / all words
- `flesch_reading_ease(text text)`: Readability: 90 easy, 30 difficult (English)
- `flesch_kincaid_grade(text text)`: US school grade needed to read it (English)
- `sentiment_score(text text)`: Finance sentiment, -1 to 1, from a word list with negation (English)
- `sentiment_label(text text)`: positive, neutral or negative
- `sentiment_words(text text)`: The words behind sentiment_score, with + or -
- `jaccard_similarity(a text, b text)`: Shared words / all words, 0 to 1
- `text_cosine(a text, b text)`: Cosine similarity of the word counts, 0 to 1
- `edit_similarity(a text, b text)`: 1 - edits needed / length
- `jaro_winkler(a text, b text)`: Similarity of names, 0 to 1

## models
- `predict('model', features[])`: Prediction of a saved model
