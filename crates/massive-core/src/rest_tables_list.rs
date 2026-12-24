&[
    // Generated from the OpenAPI description. One letter gives the type:
    // f number, i whole number, d day, t time, l list of texts, k list of {key, value}; none = text.
    Table {
        name: "splits",
        path: "/stocks/v1/splits",
        doc: "Stock splits since 1978, and announced ones",
        day: "",
        id: "id",
        sort: "execution_date.asc",
        limit: 5000,
        order: "ticker execution_date",
        columns: "ticker execution_date:d adjustment_type historical_adjustment_factor:f id \
                  split_from:f split_to:f",
    },
    Table {
        name: "dividends",
        path: "/stocks/v1/dividends",
        doc: "Cash dividends since 2000, and announced ones",
        day: "",
        id: "id",
        sort: "ex_dividend_date.asc",
        limit: 5000,
        order: "ticker ex_dividend_date",
        columns: "ticker ex_dividend_date:d cash_amount:f currency declaration_date:d \
                  distribution_type frequency:i historical_adjustment_factor:f id pay_date:d \
                  record_date:d split_adjusted_cash_amount:f",
    },
    Table {
        name: "income_statements",
        path: "/stocks/financials/v1/income-statements",
        doc: "Income statements by quarter, year and trailing twelve months",
        day: "",
        id: "",
        sort: "period_end.asc",
        limit: 10000,
        order: "cik period_end timeframe",
        columns: "cik period_end:d timeframe basic_earnings_per_share:f \
                  basic_shares_outstanding:f consolidated_net_income_loss:f cost_of_revenue:f \
                  depreciation_depletion_amortization:f diluted_earnings_per_share:f \
                  diluted_shares_outstanding:f discontinued_operations:f ebitda:f \
                  equity_in_affiliates:f extraordinary_items:f filing_date:d fiscal_quarter:i \
                  fiscal_year:i gross_profit:f income_before_income_taxes:f income_taxes:f \
                  interest_expense:f interest_income:f \
                  net_income_loss_attributable_common_shareholders:f \
                  noncontrolling_interest:f operating_income:f other_income_expense:f \
                  other_operating_expenses:f preferred_stock_dividends_declared:f \
                  research_development:f revenue:f selling_general_administrative:f tickers:l \
                  total_operating_expenses:f total_other_income_expense:f",
    },
    Table {
        name: "balance_sheets",
        path: "/stocks/financials/v1/balance-sheets",
        doc: "Balance sheets by quarter and year",
        day: "",
        id: "",
        sort: "period_end.asc",
        limit: 10000,
        order: "cik period_end timeframe",
        columns: "cik period_end:d timeframe accounts_payable:f \
                  accrued_and_other_current_liabilities:f \
                  accumulated_other_comprehensive_income:f additional_paid_in_capital:f \
                  cash_and_equivalents:f commitments_and_contingencies:f common_stock:f \
                  debt_current:f deferred_revenue_current:f filing_date:d fiscal_quarter:i \
                  fiscal_year:i goodwill:f intangible_assets_net:f inventories:f \
                  long_term_debt_and_capital_lease_obligations:f noncontrolling_interest:f \
                  other_assets:f other_current_assets:f other_equity:f \
                  other_noncurrent_liabilities:f preferred_stock:f \
                  property_plant_equipment_net:f receivables:f retained_earnings_deficit:f \
                  short_term_investments:f tickers:l total_assets:f total_current_assets:f \
                  total_current_liabilities:f total_equity:f \
                  total_equity_attributable_to_parent:f total_liabilities:f \
                  total_liabilities_and_equity:f treasury_stock:f",
    },
    Table {
        name: "cash_flow_statements",
        path: "/stocks/financials/v1/cash-flow-statements",
        doc: "Cash flow statements by quarter, year and trailing twelve months",
        day: "",
        id: "",
        sort: "period_end.asc",
        limit: 10000,
        order: "cik period_end timeframe",
        columns: "cik period_end:d timeframe \
                  cash_from_operating_activities_continuing_operations:f \
                  change_in_cash_and_equivalents:f \
                  change_in_other_operating_assets_and_liabilities_net:f \
                  depreciation_depletion_and_amortization:f dividends:f \
                  effect_of_currency_exchange_rate:f filing_date:d fiscal_quarter:i \
                  fiscal_year:i income_loss_from_discontinued_operations:f \
                  long_term_debt_issuances_repayments:f net_cash_from_financing_activities:f \
                  net_cash_from_financing_activities_continuing_operations:f \
                  net_cash_from_financing_activities_discontinued_operations:f \
                  net_cash_from_investing_activities:f \
                  net_cash_from_investing_activities_continuing_operations:f \
                  net_cash_from_investing_activities_discontinued_operations:f \
                  net_cash_from_operating_activities:f \
                  net_cash_from_operating_activities_discontinued_operations:f net_income:f \
                  noncontrolling_interests:f other_cash_adjustments:f \
                  other_financing_activities:f other_investing_activities:f \
                  other_operating_activities:f purchase_of_property_plant_and_equipment:f \
                  sale_of_property_plant_and_equipment:f \
                  short_term_debt_issuances_repayments:f tickers:l",
    },
    Table {
        name: "ratios",
        path: "/stocks/financials/v1/ratios",
        doc: "Current valuation, profitability and leverage ratios, one row per ticker",
        day: "",
        id: "",
        sort: "ticker.asc",
        limit: 10000,
        order: "ticker",
        columns: "ticker average_volume:f cash:f cik current:f event_date:d debt_to_equity:f \
                  dividend_yield:f earnings_per_share:f enterprise_value:f ev_to_ebitda:f \
                  ev_to_sales:f free_cash_flow:f market_cap:f price:f price_to_book:f \
                  price_to_cash_flow:f price_to_earnings:f price_to_free_cash_flow:f \
                  price_to_sales:f quick:f return_on_assets:f return_on_equity:f",
    },
    Table {
        name: "benzinga_news",
        path: "/benzinga/v2/news",
        doc: "Benzinga news articles with full text",
        day: "published",
        id: "benzinga_id",
        sort: "published.asc",
        limit: 10000,
        order: "published",
        columns: "published:t author benzinga_id:i body channels:l images:l last_updated:t \
                  tags:l teaser tickers:l title url",
    },
    Table {
        name: "benzinga_ratings",
        path: "/benzinga/v1/ratings",
        doc: "Analyst ratings and price targets",
        day: "",
        id: "benzinga_id",
        sort: "last_updated.asc",
        limit: 10000,
        order: "ticker event_date",
        columns: "ticker event_date:d adjusted_price_target:f analyst benzinga_analyst_id \
                  benzinga_calendar_url benzinga_firm_id benzinga_id benzinga_news_url \
                  company_name currency firm importance:i last_updated:t notes \
                  previous_adjusted_price_target:f previous_price_target:f previous_rating \
                  price_percent_change:f price_target:f price_target_action rating \
                  rating_action time",
    },
    Table {
        name: "benzinga_insights",
        path: "/benzinga/v1/analyst-insights",
        doc: "Reasoning behind analyst ratings",
        day: "",
        id: "benzinga_id",
        sort: "last_updated.asc",
        limit: 10000,
        order: "ticker event_date",
        columns: "ticker event_date:d benzinga_firm_id benzinga_id benzinga_rating_id \
                  company_name firm insight last_updated:t price_target:f rating \
                  rating_action",
    },
    Table {
        name: "benzinga_earnings",
        path: "/benzinga/v1/earnings",
        doc: "Earnings: actual, estimate and surprise, and the calendar",
        day: "",
        id: "benzinga_id",
        sort: "last_updated.asc",
        limit: 10000,
        order: "ticker event_date",
        columns: "ticker event_date:d actual_eps:f actual_revenue:f benzinga_id company_name \
                  currency date_status eps_method eps_surprise:f eps_surprise_percent:f \
                  estimated_eps:f estimated_revenue:f fiscal_period fiscal_year:i \
                  importance:i last_updated:t notes previous_eps:f previous_revenue:f \
                  revenue_method revenue_surprise:f revenue_surprise_percent:f time",
    },
    Table {
        name: "benzinga_guidance",
        path: "/benzinga/v1/guidance",
        doc: "Company guidance on earnings and revenue",
        day: "",
        id: "benzinga_id",
        sort: "last_updated.asc",
        limit: 10000,
        order: "ticker event_date",
        columns: "ticker event_date:d benzinga_id company_name currency eps_method \
                  estimated_eps_guidance:f estimated_revenue_guidance:f fiscal_period \
                  fiscal_year:i importance:i last_updated:t max_eps_guidance:f \
                  max_revenue_guidance:f min_eps_guidance:f min_revenue_guidance:f notes \
                  positioning previous_max_eps_guidance:f previous_max_revenue_guidance:f \
                  previous_min_eps_guidance:f previous_min_revenue_guidance:f release_type \
                  revenue_method time",
    },
    Table {
        name: "benzinga_bulls_bears",
        path: "/benzinga/v1/bulls-bears-say",
        doc: "Bull and bear case per stock",
        day: "",
        id: "benzinga_id",
        sort: "ticker.asc",
        limit: 5000,
        order: "ticker",
        columns: "ticker bear_case benzinga_id bull_case last_updated:t",
    },
    Table {
        name: "benzinga_calls",
        path: "/benzinga/v1/calls",
        doc: "Earnings and conference calls: schedule and status",
        day: "",
        id: "benzinga_call_id",
        sort: "start_time.asc",
        limit: 1000,
        order: "ticker start_time",
        columns: "ticker start_time:t benzinga_call_id call_title company_name created:t \
                  description duration:i end_time:t exchange fiscal_period fiscal_year:i \
                  headline last_updated:t status webcast_url",
    },
    Table {
        name: "benzinga_analysts",
        path: "/benzinga/v1/analysts",
        doc: "Analysts and their track record",
        day: "",
        id: "benzinga_id",
        sort: "full_name.asc",
        limit: 10000,
        order: "full_name",
        columns: "full_name benzinga_firm_id benzinga_id firm_name last_updated:t \
                  overall_avg_return:f overall_avg_return_percentile:f overall_success_rate:f \
                  smart_score:f total_ratings:f total_ratings_percentile:f",
    },
    Table {
        name: "benzinga_firms",
        path: "/benzinga/v1/firms",
        doc: "Analyst firms",
        day: "",
        id: "benzinga_id",
        sort: "name.asc",
        limit: 10000,
        order: "name",
        columns: "name benzinga_id currency last_updated:t",
    },
    Table {
        name: "etf_constituents",
        path: "/etf-global/v1/constituents",
        doc: "Holdings of every ETF, per day",
        day: "processed_date",
        id: "",
        sort: "composite_ticker.asc",
        limit: 5000,
        order: "composite_ticker constituent_rank",
        columns: "composite_ticker constituent_rank:i asset_class constituent_name \
                  constituent_ticker country_of_exchange currency_traded effective_date:d \
                  exchange figi isin market_value:f processed_date:d security_type sedol \
                  shares_held:f us_code weight:f",
    },
    Table {
        name: "etf_fund_flows",
        path: "/etf-global/v1/fund-flows",
        doc: "Flows, net asset value and shares outstanding of ETFs, per day",
        day: "processed_date",
        id: "",
        sort: "composite_ticker.asc",
        limit: 5000,
        order: "composite_ticker",
        columns: "composite_ticker effective_date:d fund_flow:f nav:f processed_date:d \
                  shares_outstanding:f",
    },
    Table {
        name: "etf_analytics",
        path: "/etf-global/v1/analytics",
        doc: "Risk, reward and quant scores of ETFs, per day",
        day: "processed_date",
        id: "",
        sort: "composite_ticker.asc",
        limit: 5000,
        order: "composite_ticker",
        columns: "composite_ticker effective_date:d processed_date:d \
                  quant_composite_behavioral:f quant_composite_fundamental:f \
                  quant_composite_global:f quant_composite_quality:f \
                  quant_composite_sentiment:f quant_composite_technical:f \
                  quant_fundamental_div:f quant_fundamental_pb:f quant_fundamental_pcf:f \
                  quant_fundamental_pe:f quant_global_country:f quant_global_sector:f \
                  quant_grade quant_quality_diversification:f quant_quality_firm:f \
                  quant_quality_liquidity:f quant_sentiment_iv:f quant_sentiment_pc:f \
                  quant_sentiment_si:f quant_technical_it:f quant_technical_lt:f \
                  quant_technical_st:f quant_total_score:f reward_score:f risk_country:f \
                  risk_deviation:f risk_efficiency:f risk_liquidity:f risk_structure:f \
                  risk_total_score:f risk_volatility:f",
    },
    Table {
        name: "etf_profiles",
        path: "/etf-global/v1/profiles",
        doc: "Fees, size, exposures and issuer of ETFs, per day",
        day: "processed_date",
        id: "",
        sort: "composite_ticker.asc",
        limit: 5000,
        order: "composite_ticker",
        columns: "composite_ticker administrator advisor asset_class aum:f \
                  avg_daily_trading_volume:f bid_ask_spread:f call_volume:f category \
                  coupon_exposure:k creation_fee:f creation_unit_size:f currency_exposure:k \
                  custodian description development_class discount_premium:f \
                  distribution_frequency distributor effective_date:d fee_waivers:f \
                  fiscal_year_end focus futures_commission_merchant geographic_exposure:k \
                  inception_date:d industry_exposure:k industry_group_exposure:k issuer \
                  lead_market_maker leverage_style levered_amount:f listing_exchange \
                  management_classification management_fee:f maturity_exposure:k \
                  net_expenses:f num_holdings:f options_available:i options_volume:f \
                  other_expenses:f portfolio_manager primary_benchmark processed_date:d \
                  product_type put_call_ratio:f put_volume:f region sector_exposure:k \
                  short_interest:f subadvisor subindustry_exposure:k tax_classification \
                  total_expenses:f transfer_agent trustee",
    },
    Table {
        name: "etf_taxonomies",
        path: "/etf-global/v1/taxonomies",
        doc: "Classification of ETFs, per day",
        day: "processed_date",
        id: "",
        sort: "composite_ticker.asc",
        limit: 5000,
        order: "composite_ticker",
        columns: "composite_ticker asset_class category country credit_quality_rating \
                  description development_class duration effective_date:d esg \
                  exposure_mechanism factor focus hedge_reset holdings_disclosure_frequency \
                  inception_date:d isin issuer leverage_reset leverage_style levered_amount:f \
                  management_classification management_style maturity objective \
                  primary_benchmark processed_date:d product_type rebalance_frequency \
                  reconstitution_frequency region secondary_objective selection_methodology \
                  selection_universe strategic_focus targeted_focus tax_classification \
                  us_code weighting_methodology",
    },
]
